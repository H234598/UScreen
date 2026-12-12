#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <poll.h>
#include <errno.h>
#include <time.h>
#include <dirent.h>
#include <endian.h>
#include <pthread.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <sys/eventfd.h>
#include <sys/inotify.h>
#include <sys/mman.h>
#include <sys/uio.h>
#include <stdatomic.h>
#include <stdint.h>
#include <limits.h>
#ifdef __SSE2__
#include <immintrin.h>
#endif
/* Only the public client API. The headers are upstream libevdi 1.15's, kept
   in sync with the library: the previous copies predated the
   ddcci_data_handler member of evdi_event_context, so a struct one pointer
   too short was being handed to a library that reads that member. */
#include "evdi_lib.h"

static evdi_handle g_handle = EVDI_INVALID_HANDLE;
static int g_device_index = -1;
static atomic_bool g_running = true;
/* Keep the descriptor valid until process exit, including during cleanup. */
static int g_shutdown_event = -1;

static int g_capture_fifo_fd = -1;
static const char *g_fifo_path = NULL;
static atomic_uint g_fps = 60;
static atomic_bool g_capture_frame_metadata = false;
/* Updated by the event thread under g_swap_mutex. */
static unsigned int g_early_still_repeats = 0;
static unsigned int g_early_still_generation = 0;
static atomic_uint g_display_refresh = 0;

enum {
    CAPTURE_METADATA_ENABLE = 241,
    CAPTURE_METADATA_DISABLE = 242,
    CAPTURE_STATE_QUERY = 243,
    CAPTURE_EARLY_REPEAT_ENABLE = 244,
    CAPTURE_EARLY_REPEAT_DISABLE = 245,
    CAPTURE_EARLY_REPEAT_TWO = 246,
    CAPTURE_SETTLED_START = 247,
    CAPTURE_SETTLED_DIGIT = 248,
};

/* A host may slow regular repeats for one presented picture on one FIFO.
   A missed revoke cannot leave a replacement controller in the quiet cadence. */
static struct {
    uint64_t device, inode, revision, epoch;
    long long expires_ns;
} g_settled_picture;

/* EVDI-registered framebuffer (stride-padded, written by the kernel) */
static unsigned char *g_framebuffer = NULL;
/* Last converted source. Conversion workers snapshot disjoint source bands;
   capture compares only after they join. Damage need not mean changed pixels. */
static unsigned char *g_reference_frame = NULL;
static int g_reference_valid = 0;
static int g_fb_size = 0;
static int g_mode_w = 0;
static int g_mode_h = 0;
static int g_mode_bpp = 4;
static int g_mode_stride = 0;
static volatile int g_have_mode = 0;
static int g_pin_card = -1;
static int g_dpms_on = 0;

/* Triple buffer for FIFO writes: grabber packs into g_fill, swaps with
   g_latest; writer takes g_write while streaming it out and returns the
   buffer only if it still belongs to the active mode. */
static pthread_mutex_t g_swap_mutex = PTHREAD_MUTEX_INITIALIZER;
/* Pollable alongside the FIFO so either a new frame or a departed reader
   can wake the writer. */
static int g_writer_event = -1;
/* A parked writer needs mode and shutdown events without waking for frames. */
static int g_capture_rebind_event = -1;
static unsigned char *g_fill = NULL;
static unsigned char *g_latest = NULL;
static unsigned char *g_write = NULL;
static volatile int g_latest_valid = 0;

/* Per-buffer "which chroma rows are out of date in THIS buffer", one bit per
   chroma row. Converting the whole frame every time is wasted work: a desktop
   typically changes a small band, and EVDI already tells us which.
   Why per buffer rather than one global list: with triple buffering each
   buffer was last filled at a different moment, so each is stale in a
   different set of rows. A single shared list would leave whichever buffer
   was skipped holding torn, half-updated content. Damage is therefore
   recorded into all three, and cleared only for the buffer just converted.
   The masks swap together with the buffer pointers they describe. */
static unsigned char *g_dirty_fill = NULL;
static unsigned char *g_dirty_latest = NULL;
static unsigned char *g_dirty_write = NULL;
static int g_dirty_bytes = 0;      /* size of one mask */
static int g_chroma_rows = 0;      /* mode height / 2 */
static int g_packed_size = 0;          /* NV12 frame: out_w*out_h*3/2 */

/* Optional preview with its own FIFO and wakeup. No reader means no sampling
   or scaling. */
#define PREVIEW_MAX_W 960
#define PREVIEW_MAX_H 600
#define PREVIEW_PERIOD_MS 111       /* ~9 Hz when the preview pixels change */
#define PREVIEW_WRITE_STALL_MS 100
#define PREVIEW_OPEN_RETRY_MS 50
#define FIFO_REPEAT_SUFFIX ".repeat-v1"
#define FIFO_ROWS_SUFFIX ".rows-v1"
#define PREVIEW_FIFO_CAPACITY_LIMIT (1 << 17)
#define CAPTURE_FIFO_CAPACITY_LIMIT (1 << 20)

static bool capture_fifo_repeat_requested(void) {
    const char *opt_in = getenv("USCREEN_CAPTURE_FIFO_REPEAT_V1");
    return getenv("USCREEN_SIZE_BOUND_FIFO") != NULL && opt_in && strcmp(opt_in, "1") == 0;
}

static const char *g_preview_fifo_path = NULL;
static int g_preview_fifo_fd = -1;
static int g_preview_event = -1;
static pthread_mutex_t g_preview_mutex = PTHREAD_MUTEX_INITIALIZER;
static atomic_uint g_preview_generation = 0;
static atomic_int g_preview_reader = 0;
static atomic_int g_preview_dirty = 0;
static atomic_uint g_preview_stalls = 0;
static atomic_llong g_preview_last_ms = 0;
static int g_preview_w = 0, g_preview_h = 0;
/* Protected by g_swap_mutex. A frame remains read-only until the primary
   writer relinquishes it, so preview may copy it during the FIFO write. */
static int g_preview_source_ready = 0;
static const unsigned char *g_preview_in_flight = NULL;
/* Output chroma rows changed by every publication since the last snapshot.
   Like the snapshot source, this mask is protected by g_swap_mutex. */
static unsigned char *g_preview_dirty_rows = NULL;

struct preview_snapshot {
    /* Full-size source snapshot when scaling. Unscaled previews keep their
       last snapshot in the output buffer owned by the FIFO writer. */
    unsigned char *data;
    size_t capacity;
    struct preview_area_workspace *area;
    unsigned int generation;
    int valid;
    bool check_equal_output;
    bool equal_output;
    bool retry_after_repeat;
};

static void clear_preview_snapshot(struct preview_snapshot *sample) {
    free(sample->data);
    free(sample->area);
    *sample = (struct preview_snapshot){0};
}

/* Integer downscale applied on the way to the encoder. The desktop keeps its
   native mode — window layout and scaling are unaffected — while the stream
   carries fewer pixels. That cuts both the bytes crossing into the encoder and
   the tablet's decode time, which measurements put at roughly 7-8ms fixed plus
   1.2ms per megapixel. An integer divisor means the tablet upscales by a whole
   number, avoiding resampling artefacts on top of the softness.
   1 = native, and keeps the original tight conversion loop. */
static int g_scale = 1;
static int g_out_w = 0;
static int g_out_h = 0;
static volatile int g_buffers_ready = 0;

/* How long an unchanged screen may go without a frame being re-sent.
   This is not just about the client's read timeout. The encoder's keyframe
   interval (-g) counts frames, not seconds, so the slower we feed it while
   idle, the longer the wall-clock gap between IDRs — and a client that joins
   or recovers from a drop cannot start decoding until one arrives. At 200ms
   the idle floor is 5fps, which keeps that gap bounded at a few seconds while
   still cutting idle work by an order of magnitude.
   The real fix is requesting an IDR on demand, which needs the in-process
   encoder rather than a pipe into the ffmpeg CLI. */
#define IDLE_KEEPALIVE_MS 200
#define SETTLED_KEEPALIVE_MS 1000
#define SETTLED_LEASE_MS 2500
#define SETTLED_OCTAL_DIGITS 22
#define SETTLED_WORDS 4
#define SMALL_FIFO_RESIZE_RETRY_MS 5000
#define EARLY_STILL_REPEAT_MS 100
#define VAAPI_STILL_REPEAT_MS 33
#define FIFO_WRITE_STALL_MS 250

static long long now_us(void);
/* Capture-side latency: grab → NV12 → handed to the encoder's FIFO.
   Reported as percentiles so the cost of the pipe-to-ffmpeg design can be
   compared against the decode and wire costs measured on the other side. */
#define LAT_SAMPLES 256
static bool g_capture_stats = false;
static int g_lat_us[LAT_SAMPLES];
static int g_lat_count = 0;
static long long g_latest_grab_us = 0;

static int cmp_int(const void *a, const void *b) {
    int x = *(const int *)a, y = *(const int *)b;
    return (x > y) - (x < y);
}

/* Use the same rounded rank for every percentile, including small samples. */
static int capture_percentile(const int *sorted, int count, int percent) {
    return sorted[((count - 1) * percent + 50) / 100];
}

/* Only the event loop owns EVDI requests and grabs. An immediate response
   may wait here while the previous grab is being published. */
static enum {
    UPDATE_IDLE,
    UPDATE_WAITING,
    UPDATE_READY,
} g_update_state = UPDATE_IDLE;
static unsigned int g_mode_generation = 0; /* protected by g_swap_mutex */
static volatile long long g_grab_count = 0;

/* Where the capture cycle spends its time, printed with the 5s stats. The
   two halves of the cycle are the wait for the compositor to answer a
   request and the copy out of the framebuffer; knowing both is what tells
   a slow compositor from a slow helper. */
static long long g_req_us = 0;          /* when the outstanding request was sent */
static long long g_wait_sum_us = 0;     /* request → update_ready */
static int g_wait_n = 0;
static long long g_grab_sum_us = 0;     /* evdi_grab_pixels duration */
static int g_grab_n = 0;
static int g_immediate_n = 0;           /* requests the kernel answered at once */
static int g_empty_n = 0;               /* grabs that returned no damaged rects */
/* Request the next frame as soon as the previous one has been grabbed
   instead of waiting for the next period tick. USCREEN_NO_PIPELINE=1 restores
   the strictly paced cycle for comparison. */
static int g_pipeline = 1;
static volatile long long g_last_request_ms = 0;

static void handle_signal(int sig) {
    (void)sig;
    /* A signal can reach a worker or arrive just before the event thread
       blocks. Leave a readable event in either case. */
    int saved_errno = errno;
    uint64_t wake = 1;
    while (write(g_shutdown_event, &wake, sizeof(wake)) < 0 && errno == EINTR) {}
    errno = saved_errno;
}

static bool setup_shutdown_signals(void) {
    g_shutdown_event = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (g_shutdown_event < 0)
        return false;
    struct sigaction action = { .sa_handler = handle_signal };
    sigemptyset(&action.sa_mask);
    return sigaction(SIGINT, &action, NULL) == 0 && sigaction(SIGTERM, &action, NULL) == 0;
}

static long long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static inline int row_is_dirty(const unsigned char *mask, int cy) {
    return mask == NULL || (mask[cy >> 3] & (1u << (cy & 7)));
}

static void preview_dimensions(int src_w, int src_h, int *w, int *h) {
    int out_w = src_w, out_h = src_h;
    if ((long long)out_w * PREVIEW_MAX_H > (long long)out_h * PREVIEW_MAX_W) {
        if (out_w > PREVIEW_MAX_W) {
            out_h = (int)(((long long)out_h * PREVIEW_MAX_W + out_w / 2) / out_w);
            out_w = PREVIEW_MAX_W;
        }
    } else if (out_h > PREVIEW_MAX_H) {
        out_w = (int)(((long long)out_w * PREVIEW_MAX_H + out_h / 2) / out_h);
        out_h = PREVIEW_MAX_H;
    }
    *w = (((out_w + 1) & ~1) > PREVIEW_MAX_W) ? PREVIEW_MAX_W : (out_w + 1) & ~1;
    *h = (((out_h + 1) & ~1) > PREVIEW_MAX_H) ? PREVIEW_MAX_H : (out_h + 1) & ~1;
    if (*w < 2) *w = 2;
    if (*h < 2) *h = 2;
}

/* Box filter for the common exact 2:1 scale. A step of two keeps
 * interleaved U and V independent while averaging the same four samples. */
static void preview_half_plane(const unsigned char *src, int sw,
                               unsigned char *dst, int dw, int dh, int step,
                               const unsigned char *dirty) {
    for (int y = 0; y < dh; y++) {
        if (!row_is_dirty(dirty, step == 1 ? y / 2 : y)) continue;
        const unsigned char *top = src + (size_t)(2 * y) * sw;
        const unsigned char *bottom = top + sw;
        unsigned char *out = dst + (size_t)y * dw;
        for (int x = 0; x < dw; x += step) {
            for (int c = 0; c < step; c++) {
                int at = 2 * x + c;
                out[x + c] = (top[at] + top[at + step]
                    + bottom[at] + bottom[at + step] + 2) / 4;
            }
        }
    }
}

/* Exact integer box filters for 3:1 and 4:1 preview sizes. */
static inline void preview_integer_plane(const unsigned char *src, int sw,
                                         unsigned char *dst, int dw, int dh, int step,
                                         int factor, const unsigned char *dirty) {
    const unsigned int area = factor * factor;
    for (int y = 0; y < dh; y++) {
        if (!row_is_dirty(dirty, step == 1 ? y / 2 : y)) continue;
        const unsigned char *top = src + (size_t)factor * y * sw;
        unsigned char *out = dst + (size_t)y * dw;
        for (int x = 0; x < dw; x += step) {
            for (int c = 0; c < step; c++) {
                int at = factor * x + c;
                unsigned int sum = 0;
                for (int sy = 0; sy < factor; sy++) {
                    const unsigned char *row = top + (size_t)sy * sw + at;
                    for (int sx = 0; sx < factor; sx++)
                        sum += row[sx * step];
                }
                out[x + c] = (sum + area / 2) / area;
            }
        }
    }
}

/* Exact box filter for 1280x720 previews at 960x540 and other 4:3 scales.
   Every four samples produce three with weights (3,1), (2,2), (1,3). */
static void preview_three_quarters_plane(const unsigned char *src, int sw,
                                         unsigned char *dst, int dw, int dh, int step,
                                         const unsigned char *dirty) {
    const int input_stride = sw * step;
    for (int y = 0; y < dh; y++) {
        if (!row_is_dirty(dirty, step == 1 ? y / 2 : y)) continue;
        const int phase = y % 3;
        const int top_weight = 3 - phase;
        const int bottom_weight = 1 + phase;
        const unsigned char *top = src + (size_t)(y + y / 3) * input_stride;
        const unsigned char *bottom = top + input_stride;
        unsigned char *out = dst + (size_t)y * dw * step;
        for (int x = 0; x < dw; x += 3) {
            int input = (x + x / 3) * step;
            for (int component = 0; component < step; component++) {
                int at = input + component;
                int a = top[at] * top_weight + bottom[at] * bottom_weight;
                int b = top[at + step] * top_weight + bottom[at + step] * bottom_weight;
                int c = top[at + 2 * step] * top_weight + bottom[at + 2 * step] * bottom_weight;
                int d = top[at + 3 * step] * top_weight + bottom[at + 3 * step] * bottom_weight;
                out[x * step + component] = (3 * a + b + 8) / 16;
                out[(x + 1) * step + component] = (b + c + 4) / 8;
                out[(x + 2) * step + component] = (c + 3 * d + 8) / 16;
            }
        }
    }
}

/* Eight source samples cover three output intervals on each axis.
   Keep vertical sums unrounded so each pixel is rounded once, after both axes. */
static void preview_three_eighths_plane(const unsigned char *src, int sw,
                                        unsigned char *dst, int dw, int dh, int step,
                                        const unsigned char *dirty) {
    static const unsigned char weights[3][4] = {{3, 3, 2, 0}, {1, 3, 3, 1}, {0, 2, 3, 3}};
    const int input_stride = sw * step;
    uint16_t sums[PREVIEW_MAX_W * 8 / 3];
    for (int y = 0; y < dh; y++) {
        if (!row_is_dirty(dirty, step == 1 ? y / 2 : y)) continue;
        const int phase = y % 3;
        const unsigned char *weight = weights[phase];
        const unsigned char *first = src + (size_t)(8 * (y / 3) + 2 * phase) * input_stride;
        const unsigned char *second = first + input_stride;
        const unsigned char *third = second + input_stride;
        const unsigned char *fourth = third + input_stride;
        for (int x = 0; x < input_stride; x++) {
            sums[x] = first[x] * weight[0] + second[x] * weight[1]
                + third[x] * weight[2] + fourth[x] * weight[3];
        }
        unsigned char *out = dst + (size_t)y * dw * step;
        for (int x = 0; x < dw; x += 3) {
            const uint16_t *group = sums + (8 * (x / 3)) * step;
            for (int component = 0; component < step; component++) {
                const uint16_t *s = group + component;
                int left = 3 * (s[0] + s[step]) + 2 * s[2 * step];
                int center = s[2 * step] + 3 * (s[3 * step] + s[4 * step]) + s[5 * step];
                int right = 2 * s[5 * step] + 3 * (s[6 * step] + s[7 * step]);
                out[x * step + component] = (left + 32) / 64;
                out[(x + 1) * step + component] = (center + 32) / 64;
                out[(x + 2) * step + component] = (right + 32) / 64;
            }
        }
    }
}

struct preview_span {
    int first, last;
    unsigned int head, tail;
};

struct preview_area_workspace {
    int source_width, target_width;
    struct preview_span luma[PREVIEW_MAX_W];
    struct preview_span chroma[PREVIEW_MAX_W / 2];
    unsigned int row_sums[];
};

/* Destination pixel boundaries in units of 1/dst source pixels. The edge
   weights count only the covered fractions of the first and last samples. */
static struct preview_span preview_span_for(int index, int src, int dst) {
    int start = index * src;
    int end = start + src;
    int first = start / dst;
    int last = (end - 1) / dst;
    return (struct preview_span) {
        .first = first,
        .last = last,
        .head = first == last ? src : (first + 1) * dst - start,
        .tail = end - last * dst,
    };
}

static void preview_columns(struct preview_span *columns, int sw, int dw) {
    for (int x = 0; x < dw; x++)
        columns[x] = preview_span_for(x, sw, dw);
}

/* Preserve thin strokes even at fractional scale factors: every source
   sample contributes according to its coverage. Widths are samples per
   component, and step separates U and V in the interleaved plane. */
static void preview_area_plane(const unsigned char *src, int sw, int sh,
                               unsigned char *dst, int dw, int dh, int step,
                               unsigned int *row_sums, const unsigned char *dirty,
                               const struct preview_span *columns) {
    int input_stride = sw * step;
    uint64_t area = (uint64_t)sw * sh;
    for (int y = 0; y < dh; y++) {
        if (!row_is_dirty(dirty, step == 1 ? y / 2 : y)) continue;
        struct preview_span vertical = preview_span_for(y, sh, dh);
        const unsigned char *first = src + (size_t)vertical.first * input_stride;
        for (int x = 0; x < input_stride; x++)
            row_sums[x] = first[x] * vertical.head;
        for (int sy = vertical.first + 1; sy <= vertical.last; sy++) {
            unsigned int weight = sy == vertical.last ? vertical.tail : (unsigned int)dh;
            const unsigned char *row = src + (size_t)sy * input_stride;
            for (int x = 0; x < input_stride; x++)
                row_sums[x] += row[x] * weight;
        }
        unsigned char *out = dst + (size_t)y * dw * step;
        for (int x = 0; x < dw; x++) {
            struct preview_span span = columns[x];
            for (int c = 0; c < step; c++) {
                uint64_t sum = (uint64_t)row_sums[span.first * step + c] * span.head;
                if (span.last != span.first) {
                    for (int sx = span.first + 1; sx < span.last; sx++)
                        sum += (uint64_t)row_sums[sx * step + c] * dw;
                    sum += (uint64_t)row_sums[span.last * step + c] * span.tail;
                }
                out[x * step + c] = (sum + area / 2) / area;
            }
        }
    }
}

static int preview_scale_nv12(const unsigned char *src, int sw, int sh,
                               unsigned char *dst, int dw, int dh,
                               const unsigned char *dirty,
                               struct preview_area_workspace **workspace) {
    if (sw == dw && sh == dh) {
        memcpy(dst, src, (size_t)sw * sh * 3 / 2);
        return 1;
    }
    if (sw == 2 * dw && sh == 2 * dh) {
        preview_half_plane(src, sw, dst, dw, dh, 1, dirty);
        preview_half_plane(src + (size_t)sw * sh, sw,
                           dst + (size_t)dw * dh, dw, dh / 2, 2, dirty);
        return 1;
    }
    if (sw == 4 * dw && sh == 4 * dh) {
        preview_integer_plane(src, sw, dst, dw, dh, 1, 4, dirty);
        preview_integer_plane(src + (size_t)sw * sh, sw,
                              dst + (size_t)dw * dh, dw, dh / 2, 2, 4, dirty);
        return 1;
    }
    if (sw == 3 * dw && sh == 3 * dh) {
        preview_integer_plane(src, sw, dst, dw, dh, 1, 3, dirty);
        preview_integer_plane(src + (size_t)sw * sh, sw,
                              dst + (size_t)dw * dh, dw, dh / 2, 2, 3, dirty);
        return 1;
    }
    if (3LL * sw == 4LL * dw && 3LL * sh == 4LL * dh) {
        preview_three_quarters_plane(src, sw, dst, dw, dh, 1, dirty);
        preview_three_quarters_plane(src + (size_t)sw * sh, sw / 2,
                                    dst + (size_t)dw * dh, dw / 2, dh / 2, 2, dirty);
        return 1;
    }
    if (3LL * sw == 8LL * dw && 3LL * sh == 8LL * dh) {
        preview_three_eighths_plane(src, sw, dst, dw, dh, 1, dirty);
        preview_three_eighths_plane(src + (size_t)sw * sh, sw / 2,
                                    dst + (size_t)dw * dh, dw / 2, dh / 2, 2, dirty);
        return 1;
    }
    /* Fractional previews share the same horizontal coverage between
       pictures. Rebuild it only when the source or preview width changes. */
    struct preview_area_workspace *area = *workspace;
    if (!area || area->source_width != sw || area->target_width != dw) {
        area = realloc(area, sizeof(*area) + (size_t)sw * sizeof(*area->row_sums));
        if (!area) return 0;
        *workspace = area;
        area->source_width = sw;
        area->target_width = dw;
        preview_columns(area->luma, sw, dw);
        preview_columns(area->chroma, sw / 2, dw / 2);
    }
    preview_area_plane(src, sw, sh, dst, dw, dh, 1, area->row_sums, dirty, area->luma);
    preview_area_plane(src + (size_t)sw * sh, sw / 2, sh / 2,
                       dst + (size_t)dw * dh, dw / 2, dh / 2, 2, area->row_sums, dirty, area->chroma);
    return 1;
}

static void notify_event(int fd) {
    if (fd < 0) return;
    while (eventfd_write(fd, 1) < 0 && errno == EINTR) {}
}

/* Look for the next set or clear row, ignoring padding in the final byte. */
static inline int next_mask_row(const unsigned char *mask, int row, int rows, bool set) {
    if (row >= rows) return rows;
    const unsigned int flip = set ? 0u : 0xffu;
    int byte = row >> 3;
    unsigned int bits = (mask[byte] ^ flip) & (0xffu << (row & 7));
    if (bits) {
        int next = byte * 8 + __builtin_ctz(bits);
        return next < rows ? next : rows;
    }

    /* Skip whole words after the first byte. Only load complete mask bytes
       so unaligned masks and short allocations keep the same bounds. */
    const int full_bytes = rows / 8;
    const uint64_t word_flip = set ? 0 : UINT64_MAX;
    for (++byte; full_bytes - byte >= 8; byte += 8) {
        uint64_t word;
        memcpy(&word, mask + byte, sizeof(word));
        word = le64toh(word) ^ word_flip;
        if (word) return byte * 8 + __builtin_ctzll(word);
    }

    const int bytes = (rows + 7) / 8;
    for (; byte < bytes; ++byte) {
        bits = mask[byte] ^ flip;
        if (bits) {
            int next = byte * 8 + __builtin_ctz(bits);
            return next < rows ? next : rows;
        }
    }
    return rows;
}

/* Copy matching Y/UV runs and report whether any source rows were reused. */
static bool copy_nv12_rows(unsigned char *dst, const unsigned char *src, size_t width,
                          int height, const unsigned char *dirty) {
    int rows = height / 2;
    size_t uv_offset = width * height;
    if (next_mask_row(dirty, 0, rows, false) == rows) {
        memcpy(dst, src, uv_offset + uv_offset / 2);
        return false;
    }

    int first = next_mask_row(dirty, 0, rows, true);
    while (first < rows) {
        int end = next_mask_row(dirty, first, rows, false);
        size_t y = 2 * width * first;
        size_t uv = uv_offset + width * first;
        size_t bytes = width * (end - first);
        memcpy(dst + y, src + y, 2 * bytes);
        memcpy(dst + uv, src + uv, bytes);
        first = next_mask_row(dirty, end, rows, true);
    }
    return true;
}

/* Caller holds g_swap_mutex. The writer may already have taken this frame. */
static const unsigned char *latest_frame_locked(void) {
    if (g_latest_valid) return g_latest;
    return g_write ? g_write : g_preview_in_flight;
}

/* A destination chroma row covers the same vertical interval as its two luma
   rows. Mark every output interval intersecting a dirty source row pair. */
static int preview_project_fragmented_rows(unsigned char *scaled, const unsigned char *source,
                                           int start, int input_rows, int output_rows) {
    int marked = 0;
    for (int cy = start; cy < input_rows; cy++) {
        if (!row_is_dirty(source, cy)) continue;
        int first = (int)((long long)cy * output_rows / input_rows);
        int last = (int)(((long long)(cy + 1) * output_rows - 1) / input_rows);
        for (int row = first; row <= last; row++) {
            if (!row_is_dirty(scaled, row)) marked++;
            scaled[row >> 3] |= (unsigned char)(1u << (row & 7));
        }
    }
    return marked;
}

static bool preview_scaled_dirty_rows(unsigned char *scaled, const unsigned char *source,
                                      int sh, int dh) {
    const int input_rows = sh / 2, output_rows = dh / 2;
    int marked = 0;
    int output_end = 0;
    int source_end = 0;
    int isolated = 0;
    int start = next_mask_row(source, 0, input_rows, true);
    while (start < input_rows) {
        int end = next_mask_row(source, start, input_rows, false);
        /* Successive isolated rows gain nothing from finding runs twice.
           Keep the grouped scan for gaps and for ordinary spans of damage. */
        isolated = end - start == 1 && start - source_end <= 2 ? isolated + 1 : 0;
        if (isolated == 8) {
            marked += preview_project_fragmented_rows(scaled, source, start, input_rows, output_rows);
            break;
        }
        int first = (int)((long long)start * output_rows / input_rows);
        int next_end = (int)(((long long)end * output_rows - 1) / input_rows) + 1;
        // Separate source runs may touch the same scaled row.
        if (first < output_end) first = output_end;
        for (int row = first; row < next_end; row++) {
            if (!row_is_dirty(scaled, row)) marked++;
            scaled[row >> 3] |= (unsigned char)(1u << (row & 7));
        }
        output_end = next_end;
        source_end = end;
        start = next_mask_row(source, end, input_rows, true);
    }
    return marked < output_rows;
}

static int small_preview_dirty_span(const unsigned char *mask, int rows, int *first) {
    *first = next_mask_row(mask, 0, rows, true);
    if (*first == rows) return 0;
    int end = next_mask_row(mask, *first, rows, false);
    if (end - *first > 2 || next_mask_row(mask, end, rows, true) < rows) return 0;
    return end - *first;
}

enum { PREVIEW_COMPARE_PAIRS = 8 };

/* Collect sparse output rows before touching the previous pixels. A wider
   update takes the usual full-record path without copying an entire frame. */
static int preview_comparison_rows(const unsigned char *mask, int rows,
                                   int selected[PREVIEW_COMPARE_PAIRS]) {
    int count = 0;
    for (int row = next_mask_row(mask, 0, rows, true); row < rows;
            row = next_mask_row(mask, row + 1, rows, true)) {
        if (count == PREVIEW_COMPARE_PAIRS) return 0;
        selected[count++] = row;
    }
    return count;
}

enum preview_row_match {
    PREVIEW_ROWS_UNCHECKED,
    PREVIEW_ROWS_EQUAL,
    PREVIEW_ROWS_DIFFERENT,
};

static bool same_preview_span(const unsigned char *previous, const unsigned char *current,
                              size_t width, int height, int first, int pairs) {
    size_t y = 2 * width * first;
    size_t uv = width * height + width * first;
    size_t bytes = width * pairs;
    return memcmp(previous + y, current + y, 2 * bytes) == 0
        && memcmp(previous + uv, current + uv, bytes) == 0;
}

static enum preview_row_match compare_unscaled_preview_rows(const unsigned char *previous,
        const unsigned char *current, size_t width, int height, const unsigned char *dirty, bool early) {
    int first;
    int pairs = small_preview_dirty_span(dirty, height / 2, &first);
    if (pairs)
        return same_preview_span(previous, current, width, height, first, pairs)
            ? PREVIEW_ROWS_EQUAL : PREVIEW_ROWS_DIFFERENT;
    if (early) return PREVIEW_ROWS_UNCHECKED;

    int selected[PREVIEW_COMPARE_PAIRS];
    int count = preview_comparison_rows(dirty, height / 2, selected);
    if (!count) return PREVIEW_ROWS_UNCHECKED;
    for (int i = 0; i < count; i++) {
        if (!same_preview_span(previous, current, width, height, selected[i], 1))
            return PREVIEW_ROWS_DIFFERENT;
    }
    return PREVIEW_ROWS_EQUAL;
}

/* Return a preview or set a finite deadline if pacing or memory pressure
   deferred the sample. Only the writer owns the previous output, so unchanged
   rows may stay in place after its last write. */
static unsigned char *preview_sample_latest(unsigned int generation,
        struct preview_snapshot *sample, size_t *frame_size, long long *retry_ms,
        unsigned char *previous, size_t previous_size) {
    sample->equal_output = false;
    if (!atomic_load(&g_preview_dirty)) return NULL;
    long long now = now_ms();
    long long due = atomic_load(&g_preview_last_ms) + PREVIEW_PERIOD_MS;
    bool early = now < due;
    if (early && !(sample->retry_after_repeat && sample->valid && sample->generation == generation)) {
        *retry_ms = due;
        return NULL;
    }
    sample->retry_after_repeat = false;

    int w, h, dw, dh;
    unsigned char *frame = NULL;
    unsigned char scaled_dirty[(PREVIEW_MAX_H / 2 + 7) / 8] = {0};
    bool reuse_scaled = false;
    bool equal_unscaled = false;
    int early_first = 0, early_pairs = 0;
    for (;;) {
        pthread_mutex_lock(&g_swap_mutex);
        const unsigned char *current = latest_frame_locked();
        if (!g_buffers_ready || !g_preview_source_ready || !current
                || generation != atomic_load(&g_preview_generation)) {
            pthread_mutex_unlock(&g_swap_mutex);
            return NULL;
        }
        w = g_out_w;
        h = g_out_h;
        size_t size = (size_t)g_packed_size;
        preview_dimensions(w, h, &dw, &dh);
        *frame_size = (size_t)dw * dh * 3 / 2;
        bool scaled = w != dw || h != dh;
        if (!scaled && previous && previous_size == *frame_size)
            frame = previous;
        bool fits = scaled ? sample->capacity >= size : sample->capacity == size;
        bool reuse = (scaled || frame) && sample->valid && sample->generation == generation
            && g_preview_dirty_rows;
        enum preview_row_match match = PREVIEW_ROWS_UNCHECKED;
        if (reuse && frame && sample->check_equal_output)
            match = compare_unscaled_preview_rows(frame, current, w, h, g_preview_dirty_rows, early);
        if (early) {
            /* Keep speculative scaling bounded in both the source snapshot
               and the output. The writer already owns the complete output. */
            if (scaled && reuse && fits && sample->check_equal_output
                    && previous && previous_size == *frame_size) {
                early_pairs = small_preview_dirty_span(g_preview_dirty_rows, h / 2, &early_first);
                if (early_pairs && preview_scaled_dirty_rows(scaled_dirty, g_preview_dirty_rows, h, dh)) {
                    int first;
                    reuse_scaled = small_preview_dirty_span(scaled_dirty, dh / 2, &first) > 0;
                }
            }
            if (!reuse_scaled && match != PREVIEW_ROWS_DIFFERENT) {
                pthread_mutex_unlock(&g_swap_mutex);
                *retry_ms = due;
                return NULL;
            }
        }
        if (frame || fits) {
            unsigned char *snapshot = frame ? frame : sample->data;
            if (reuse) {
                equal_unscaled = match == PREVIEW_ROWS_EQUAL;
                if (!equal_unscaled) {
                    bool reused_rows = copy_nv12_rows(snapshot, current, w, h, g_preview_dirty_rows);
                    if (!early && scaled && reused_rows && previous && previous_size == *frame_size)
                        reuse_scaled = preview_scaled_dirty_rows(scaled_dirty, g_preview_dirty_rows, h, dh);
                }
            } else {
                memcpy(snapshot, current, size);
            }
            if (!scaled && !frame) {
                /* The first unscaled snapshot is already the complete output. */
                frame = sample->data;
                sample->data = NULL;
                sample->capacity = 0;
            }
            sample->valid = 1;
            sample->generation = generation;
            if (g_preview_dirty_rows)
                memset(g_preview_dirty_rows, 0, (size_t)g_dirty_bytes);
            atomic_store(&g_preview_dirty, 0);
            pthread_mutex_unlock(&g_swap_mutex);
            break;
        }
        pthread_mutex_unlock(&g_swap_mutex);
        unsigned char *resized = realloc(sample->data, size);
        if (!resized) {
            *retry_ms = now_ms() + 50;
            return NULL;
        }
        sample->data = resized;
        sample->capacity = size;
        sample->valid = 0;
    }

    long long sampled_ms = now_ms();
    int selected[PREVIEW_COMPARE_PAIRS];
    unsigned char before[3 * PREVIEW_COMPARE_PAIRS * PREVIEW_MAX_W];
    bool equal_output = equal_unscaled;
    /* A small source change can round away at any scale. A source row pair
       can intersect two output pairs when the box boundaries do not align. */
    if (!frame) {
        frame = previous && previous_size == *frame_size ? previous : malloc(*frame_size);
        const int compare_pairs = sample->check_equal_output && reuse_scaled
            ? preview_comparison_rows(scaled_dirty, dh / 2, selected) : 0;
        const size_t luma_size = (size_t)dw * dh;
        for (int i = 0; i < compare_pairs; i++) {
            size_t row = (size_t)selected[i] * dw;
            unsigned char *saved = before + (size_t)i * dw * 3;
            memcpy(saved, frame + 2 * row, (size_t)dw * 2);
            memcpy(saved + 2 * dw, frame + luma_size + row, dw);
        }
        /* Fractional scaling allocates its workspace before writing any pixels. */
        if (!frame || !preview_scale_nv12(sample->data, w, h, frame, dw, dh,
                                         reuse_scaled ? scaled_dirty : NULL, &sample->area)) {
            if (frame != previous) free(frame);
            /* Our source snapshot advanced but the caller still owns the older output. */
            sample->valid = 0;
            atomic_store(&g_preview_dirty, 1);
            *retry_ms = now_ms() + 50;
            return NULL;
        }
        equal_output = compare_pairs != 0;
        for (int i = 0; i < compare_pairs && equal_output; i++) {
            size_t row = (size_t)selected[i] * dw;
            const unsigned char *saved = before + (size_t)i * dw * 3;
            equal_output = memcmp(saved, frame + 2 * row, (size_t)dw * 2) == 0
                && memcmp(saved + 2 * dw, frame + luma_size + row, dw) == 0;
        }
    }
    if (early && equal_output) {
        /* Scaling left the output alone. Keep the scheduled repeat eligible,
           merging the sampled rows with any damage received during scaling. */
        pthread_mutex_lock(&g_swap_mutex);
        if (g_buffers_ready && generation == atomic_load(&g_preview_generation)) {
            for (int row = early_first; row < early_first + early_pairs; row++)
                g_preview_dirty_rows[row >> 3] |= (unsigned char)(1u << (row & 7));
            atomic_store(&g_preview_dirty, 1);
        }
        pthread_mutex_unlock(&g_swap_mutex);
        *retry_ms = due;
        return NULL;
    }

    pthread_mutex_lock(&g_preview_mutex);
    int current_generation = generation == atomic_load(&g_preview_generation);
    if (current_generation) atomic_store(&g_preview_last_ms, sampled_ms);
    pthread_mutex_unlock(&g_preview_mutex);
    if (!current_generation) {
        if (frame != previous) free(frame);
        return NULL;
    }
    sample->retry_after_repeat = equal_output;
    sample->equal_output = equal_output;
    return frame;
}

/* A buffered wake cannot be lost between sampling and sleeping. Keep the
   FIFO in the wait set so a departing reader also wakes an idle writer. */
static int preview_wait(long long deadline) {
    struct pollfd fds[] = {
        { .fd = g_preview_event, .events = POLLIN },
        { .fd = g_preview_fifo_fd, .events = 0 },
    };
    long long delay = deadline < 0 ? -1 : deadline - now_ms();
    int timeout = deadline < 0 ? -1 : delay > 0 ? (int)delay : 0;
    int ready = poll(fds, 2, timeout);
    if (ready > 0 && (fds[0].revents & POLLIN)) {
        eventfd_t wake;
        eventfd_read(g_preview_event, &wake);
    }
    return ready > 0 && (fds[1].revents & (POLLERR | POLLHUP | POLLNVAL));
}

static int watch_preview_fifos(const char *fifo, const char *tagged_fifo) {
    char directory[PATH_MAX];
    const char *slash = strrchr(fifo, '/');
    const char *parent = ".";
    if (slash) {
        size_t length = slash == fifo ? 1 : (size_t)(slash - fifo);
        memcpy(directory, fifo, length);
        directory[length] = '\0';
        parent = directory;
    }

    int watch = inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
    if (watch < 0) return -1;
    if (inotify_add_watch(watch, parent,
            IN_ONLYDIR | IN_CREATE | IN_MOVED_TO | IN_MOVE_SELF | IN_DELETE_SELF) < 0) {
        close(watch);
        return -1;
    }
    /* A directory-wide IN_OPEN wakes every parked preview for unrelated
       readers. Watch opens on the two expected paths instead. A newly
       created or replaced path wakes the directory watch. */
    const char *paths[] = { fifo, tagged_fifo };
    for (size_t i = 0; i < sizeof(paths) / sizeof(paths[0]); i++) {
        if (paths[i] && inotify_add_watch(watch, paths[i],
                IN_OPEN | IN_ATTRIB | IN_MOVE_SELF | IN_DELETE_SELF | IN_DONT_FOLLOW) < 0
                && errno != ENOENT) {
            close(watch);
            return -1;
        }
    }
    return watch;
}

static void wait_for_preview_reader(int *watch, const char *fifo, const char *tagged_fifo) {
    const char *slash = strrchr(fifo, '/');
    const char *name = slash ? slash + 1 : fifo;
    const char *tagged_slash = tagged_fifo ? strrchr(tagged_fifo, '/') : NULL;
    const char *tagged_name = tagged_slash ? tagged_slash + 1 : tagged_fifo;
    struct pollfd fds[] = {
        { .fd = g_preview_event, .events = POLLIN },
        { .fd = *watch, .events = POLLIN },
    };
    while (g_running && poll(fds, 2, *watch < 0 ? PREVIEW_OPEN_RETRY_MS : -1) > 0) {
        if (fds[0].revents & POLLIN) {
            eventfd_t wake;
            eventfd_read(g_preview_event, &wake);
            return;
        }
        _Alignas(struct inotify_event) unsigned char events[4096];
        ssize_t size = read(*watch, events, sizeof(events));
        if (size < 0 && (errno == EAGAIN || errno == EINTR)
                && !(fds[1].revents & (POLLERR | POLLHUP | POLLNVAL)))
            continue;
        bool invalidated = size <= 0 || (fds[1].revents & (POLLERR | POLLHUP | POLLNVAL));
        bool retry_open = false;
        for (ssize_t offset = 0; offset < size;) {
            const struct inotify_event *event = (const struct inotify_event *)(events + offset);
            offset += sizeof(*event) + event->len;
            /* An overflow can hide a directory removal as well as an open. */
            invalidated |= (event->mask & (IN_Q_OVERFLOW | IN_IGNORED | IN_MOVE_SELF | IN_DELETE_SELF)) != 0;
            if (event->len) {
                retry_open |= !strcmp(event->name, name)
                    || (tagged_name && !strcmp(event->name, tagged_name));
            } else {
                retry_open |= (event->mask & (IN_OPEN | IN_ATTRIB)) != 0;
            }
        }
        if (invalidated) {
            close(*watch);
            *watch = -1;
            return;
        }
        if (retry_open) return;
    }
}

static bool grow_capture_fifo(int fd, int limit) {
    const int minimum_capacity = 1 << 16;
    if (limit < minimum_capacity) return false;
    int capacity = fcntl(fd, F_GETPIPE_SZ);
    /* A large request can be refused while a smaller increase is allowed. */
    for (int size = CAPTURE_FIFO_CAPACITY_LIMIT; size >= minimum_capacity && size > capacity; size >>= 1)
        if (size <= limit && fcntl(fd, F_SETPIPE_SZ, size) >= 0) return true;
    return capacity >= minimum_capacity;
}

struct stalled_preview_fifo {
    struct stat identity;
    bool pending;
};

static int try_open_preview_fifo(const char *path, bool tagged,
        const struct stalled_preview_fifo stalled[2], bool *retry) {
    struct stat expected, opened;
    *retry = false;
    if (lstat(path, &expected) < 0) {
        *retry = errno != ENOENT;
        return -1;
    }
    /* A foreign file remains in place. Opening it would enqueue our own
       IN_OPEN every time and keep the preview thread spinning. */
    if (!S_ISFIFO(expected.st_mode) || (tagged && expected.st_nlink != 1))
        return -1;
    for (int i = 0; i < 2; i++) {
        if (stalled[i].pending && expected.st_dev == stalled[i].identity.st_dev
                && expected.st_ino == stalled[i].identity.st_ino)
            return -1;
    }

    int fd = open(path, O_WRONLY | O_NONBLOCK | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0) {
        *retry = errno != ENOENT && errno != ENXIO;
        return -1;
    }
    /* A tagged endpoint must never be a hard link to the raw FIFO. */
    if (fstat(fd, &opened) == 0 && S_ISFIFO(opened.st_mode)
            && (!tagged || opened.st_nlink == 1)
            && opened.st_dev == expected.st_dev && opened.st_ino == expected.st_ino)
        return fd;
    close(fd);
    *retry = true;
    return -1;
}

static int try_open_preview_output(const char *raw_path, const char *tagged_path,
        const struct stalled_preview_fifo stalled[2], bool *tagged, bool *retry) {
    bool retry_tagged = false;
    int fd = tagged_path ? try_open_preview_fifo(tagged_path, true, stalled, &retry_tagged) : -1;
    *tagged = fd >= 0;
    *retry = false;
    if (fd < 0)
        fd = try_open_preview_fifo(raw_path, false, stalled, retry);
    *retry |= retry_tagged;
    return fd;
}

static void *preview_writer_thread(void *arg) {
    (void)arg;
    unsigned int opened_generation = 0;
    int opened_w = 0, opened_h = 0;
    unsigned char *last_frame = NULL;
    struct preview_snapshot sample = {0};
    size_t last_size = 0;
    long long last_write_ms = 0;
    bool tagged = false, have_full_record = false;
    struct stalled_preview_fifo stalled[2] = {0};
    while (g_running) {
        pthread_mutex_lock(&g_preview_mutex);
        int w = g_preview_w, h = g_preview_h;
        unsigned int generation = atomic_load(&g_preview_generation);
        pthread_mutex_unlock(&g_preview_mutex);
        if (g_preview_fifo_fd >= 0 && opened_generation != generation) {
            free(last_frame);
            last_frame = NULL;
            last_size = 0;
            have_full_record = false;
            if (w != opened_w || h != opened_h) {
                close(g_preview_fifo_fd);
                g_preview_fifo_fd = -1;
                atomic_store(&g_preview_reader, 0);
            } else {
                opened_generation = generation;
            }
        }
        if (g_preview_fifo_fd < 0) {
            clear_preview_snapshot(&sample);
            if (w < 2 || h < 2) { preview_wait(-1); continue; }
            char path[PATH_MAX], tagged_path[PATH_MAX];
            if (snprintf(path, sizeof(path), "%s.%dx%d", g_preview_fifo_path, w, h)
                    >= (int)sizeof(path)) break;
            int tagged_len = snprintf(tagged_path, sizeof(tagged_path), "%s%s", path, FIFO_REPEAT_SUFFIX);
            const char *tagged_fifo = tagged_len >= 0 && tagged_len < (int)sizeof(tagged_path) ? tagged_path : NULL;
            bool retry;
            int fd = try_open_preview_output(path, tagged_fifo, stalled, &tagged, &retry);
            if (fd < 0 && !retry) {
                /* An active reader gets the descriptor before the watcher.
                   Probe again after installing it to catch a reader that
                   opened before inotify could observe it. */
                int reader_watch = watch_preview_fifos(path, tagged_fifo);
                if (reader_watch >= 0)
                    fd = try_open_preview_output(path, tagged_fifo, stalled, &tagged, &retry);
                if (fd < 0 && !retry)
                    wait_for_preview_reader(&reader_watch, path, tagged_fifo);
                if (reader_watch >= 0) close(reader_watch);
            }
            if (fd < 0) {
                /* An already-open reader may send no further events. Ignore
                   filesystem notifications during a transient retry. */
                if (retry)
                    preview_wait(now_ms() + PREVIEW_OPEN_RETRY_MS);
                continue;
            }
            /* Batch larger writes when a picture spans at least six chunks.
               Keep the kernel default for smaller previews. */
            if (w * h * 3 / 2 >= 6 * PREVIEW_FIFO_CAPACITY_LIMIT)
                (void)grow_capture_fifo(fd, PREVIEW_FIFO_CAPACITY_LIMIT);
            g_preview_fifo_fd = fd;
            opened_generation = generation;
            opened_w = w;
            opened_h = h;
            stalled[tagged].pending = false;
            have_full_record = false;
            free(last_frame);
            last_frame = NULL;
            last_size = 0;
            atomic_store(&g_preview_reader, 1);
            atomic_store(&g_preview_last_ms, 0);
            atomic_store(&g_preview_dirty, 1);
        }
        size_t remaining = 0;
        long long retry_ms = -1;
        unsigned int frame_generation = opened_generation;
        sample.check_equal_output = tagged && have_full_record;
        unsigned char *frame = preview_sample_latest(frame_generation,
                &sample, &remaining, &retry_ms, last_frame, last_size);
        bool repeat = sample.equal_output;
        if (!frame) {
            if (last_frame) {
                long long keepalive_ms = last_write_ms + IDLE_KEEPALIVE_MS;
                if (now_ms() >= keepalive_ms) {
                    frame = last_frame;
                    remaining = last_size;
                    repeat = tagged && have_full_record;
                } else if (retry_ms < 0 || keepalive_ms < retry_ms) {
                    retry_ms = keepalive_ms;
                }
            }
        }
        if (!frame) {
            if (preview_wait(retry_ms)) {
                close(g_preview_fifo_fd);
                g_preview_fifo_fd = -1;
                atomic_store(&g_preview_reader, 0);
            }
            continue;
        }
        if (frame_generation != atomic_load(&g_preview_generation)) {
            if (frame != last_frame) free(frame);
            continue;
        }
        if (frame != last_frame) {
            free(last_frame);
            last_frame = frame;
            last_size = remaining;
        }
        unsigned char *ptr = frame;
        unsigned char tag = repeat ? 1 : 0;
        bool tag_pending = tagged;
        bool stale_repeat = false;
        if (repeat) remaining = 0;
        long long deadline = now_ms() + PREVIEW_WRITE_STALL_MS;
        bool first_write = true;
        while ((tag_pending || remaining) && g_running) {
            if (frame_generation != atomic_load(&g_preview_generation)) {
                pthread_mutex_lock(&g_preview_mutex);
                int changed_size = g_preview_w != opened_w || g_preview_h != opened_h;
                pthread_mutex_unlock(&g_preview_mutex);
                if (changed_size) break;
            }
            struct pollfd pfd = { .fd = g_preview_fifo_fd, .events = POLLOUT };
            long long wait = first_write ? 0 : deadline - now_ms();
            /* A descheduled writer gets one progress attempt after the reader drains. */
            bool expired_write_attempt = !first_write && wait <= 0;
            if (wait > 0) {
                int ready = poll(&pfd, 1, (int)wait);
                if (ready < 0 && errno == EINTR) continue;
                if (ready < 0 || (pfd.revents & (POLLERR | POLLHUP | POLLNVAL))) break;
                expired_write_attempt = ready == 0;
            }
            first_write = false;
            ssize_t n;
            if (repeat) {
                /* Poll may have slept through a mode change. Serialize the
                   nonblocking repeat byte with that generation transition. */
                pthread_mutex_lock(&g_preview_mutex);
                stale_repeat = frame_generation != atomic_load(&g_preview_generation);
                n = stale_repeat ? 0 : write(g_preview_fifo_fd, &tag, 1);
                pthread_mutex_unlock(&g_preview_mutex);
            } else if (tag_pending) {
                struct iovec pieces[] = { { &tag, 1 }, { ptr, remaining } };
                n = writev(g_preview_fifo_fd, pieces, 2);
            } else {
                n = write(g_preview_fifo_fd, ptr, remaining);
            }
            if (n < 0 && (errno == EINTR || errno == EAGAIN) && !expired_write_attempt) continue;
            if (n <= 0) break;
            if (tag_pending) {
                tag_pending = false;
                n--;
            }
            ptr += n;
            remaining -= (size_t)n;
            deadline = now_ms() + PREVIEW_WRITE_STALL_MS;
        }
        if (stale_repeat) continue;
        if (!tag_pending && !remaining) {
            last_write_ms = now_ms();
            if (!repeat) have_full_record = true;
        } else if (g_preview_fifo_fd >= 0) {
            atomic_fetch_add(&g_preview_stalls, 1);
            stalled[tagged].pending = fstat(g_preview_fifo_fd, &stalled[tagged].identity) == 0;
            close(g_preview_fifo_fd);
            g_preview_fifo_fd = -1;
            atomic_store(&g_preview_reader, 0);
            free(last_frame);
            last_frame = NULL;
            last_size = 0;
        }
    }
    if (g_preview_fifo_fd >= 0) close(g_preview_fifo_fd);
    g_preview_fifo_fd = -1;
    free(last_frame);
    clear_preview_snapshot(&sample);
    atomic_store(&g_preview_reader, 0);
    return NULL;
}

static long long now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}

static void on_dpms(int dpms_mode, void *user_data) {
    (void)user_data;
    g_dpms_on = (dpms_mode == 0) ? 1 : 0;
    fprintf(stderr, "[evdi-helper] DPMS: %d (%s)\n", dpms_mode, g_dpms_on ? "ON" : "OFF");
}

/* --- BGRA -> NV12 conversion -------------------------------------------
   The kernel hands us a 32-bit BGRA framebuffer (21.9 MB at 2960x1848).
   Feeding that raw to the encoder is memory-bandwidth bound: it gets copied
   three times per frame (pack + pipe write + pipe read), which caps the
   pipeline around 70 fps even though NVENC itself sits near-idle. NV12 is
   1.5 bytes/px (8.2 MB) — 2.7x less data through every stage — and NVENC
   accepts it natively, so the encoder no longer color-converts either.

   Conversion uses BT.709 limited-range coefficients (matching the bt709 and
   `-color_range tv` tags the encoder writes) and is split across a small
   thread pool so it costs ~1 ms rather than stalling the capture loop.

   Full range was tried and reverted. It is theoretically better — 256 levels
   instead of 220 — but this tablet's decoder does not act on the SPS
   full-range flag even when the format also declares COLOR_RANGE_FULL: it
   assumes limited range, stretches the levels downwards and visibly crushes
   shadows. Limited range costs precision, not range (the decoder expands
   16-235 back to 0-255), so the only real exposure is slight banding in
   gradients, which is the lesser problem by a wide margin. */

/* Byte offsets of the red, green and blue samples inside one 32-bit pixel.
   The framebuffer is not always BGRA: the compositor picks the DRM format and
   libevdi reports it in the mode event. ARGB8888/XRGB8888 are B,G,R,x in
   memory (the default); ABGR8888/XBGR8888 are R,G,B,x. Reading the second as
   the first swaps red and blue — a blue desktop arrives orange on the tablet.
   Only changed from the mode callback, which runs on the thread that also
   dispatches conversions, so the workers never see it change under them. */
static int g_off_r = 2, g_off_g = 1, g_off_b = 0;

#define FOURCC(a, b, c, d) ((unsigned)(a) | ((unsigned)(b) << 8) | \
                            ((unsigned)(c) << 16) | ((unsigned)(d) << 24))

static int set_pixel_order(unsigned int fmt) {
    int r = 2, g = 1, b = 0, known = 1;
    switch (fmt) {
    case FOURCC('A','R','2','4'): case FOURCC('X','R','2','4'):  /* B,G,R,x */
        break;
    case FOURCC('A','B','2','4'): case FOURCC('X','B','2','4'):  /* R,G,B,x */
        r = 0; g = 1; b = 2; break;
    case FOURCC('R','A','2','4'): case FOURCC('R','X','2','4'):  /* x,B,G,R */
        r = 3; g = 2; b = 1; break;
    case FOURCC('B','A','2','4'): case FOURCC('B','X','2','4'):  /* x,R,G,B */
        r = 1; g = 2; b = 3; break;
    default:
        known = 0;      /* 0 = not reported by an old libevdi: keep BGRA */
        break;
    }
    int changed = g_off_r != r || g_off_g != g || g_off_b != b;
    if (changed)
        fprintf(stderr, "[evdi-helper] Pixel format 0x%x: red at byte %d, blue at byte %d\n",
                fmt, r, b);
    if (!known && fmt != 0)
        fprintf(stderr, "[evdi-helper] Unknown pixel format 0x%x — assuming BGRA\n", fmt);
    g_off_r = r; g_off_g = g; g_off_b = b;
    return changed;
}

typedef struct {
    const unsigned char *src;   /* 32-bit pixels, stride-padded; see g_off_* */
    unsigned char *ydst;        /* Y plane, ow bytes/row */
    unsigned char *uvdst;       /* interleaved CbCr, ow bytes per chroma row */
    int h, stride;              /* source height and row stride */
    int ow, oh;                 /* cropped, even destination dimensions */
    int scale;                  /* 1 = no downscale */
    int cy0, cy1;               /* chroma-row range [cy0, cy1) this job owns */
    const unsigned char *dirty; /* NULL = convert everything */
    const unsigned char *reference_dirty; /* NULL = snapshot every converted row */
} conv_job_t;

static inline void snapshot_source_rows(const conv_job_t *j, int cy) {
    if (!g_reference_frame || g_mode_bpp != 4 || !row_is_dirty(j->reference_dirty, cy)) return;
    int y0 = cy * 2 * j->scale, rows = 2 * j->scale;
    if (y0 >= j->h) return;
    if (rows > j->h - y0) rows = j->h - y0;
    size_t offset = (size_t)y0 * j->stride;
    memcpy(g_reference_frame + offset, j->src + offset, (size_t)rows * j->stride);
}

/* Downscaling variant: every output pixel is the mean of a scale x scale
   source block, and each chroma sample the mean of the 2*scale square it
   covers. Box averaging rather than point sampling — dropping pixels would
   alias hard on desktop content, where single-pixel lines are everywhere. */
/* Mean (b,g,r) of every output pixel of source rows [src_y0, src_y0 + n).

   Two colour channels are summed per 32-bit add: a pixel is split into its
   even bytes (v & 0x00FF00FF) and odd bytes ((v >> 8) & 0x00FF00FF), each
   pair sitting in its own 16-bit lane, so a whole n x n block (n <= 4, at
   most 16 x 255) is summed without a lane overflowing. Loading and
   zero-extending single bytes one channel at a time was what made the scaled
   path four times slower per pixel than the unscaled one. The block size is a
   compile-time constant in the common cases, so the inner loop unrolls and
   the division by n*n becomes a shift or a multiply. */
typedef uint32_t __attribute__((may_alias)) u32a;
#define SWAR_LANES 0x00FF00FFu

#define SWAR_ROWS(N)                                                           \
    for (int dy = 0; dy < (N); dy++) {                                         \
        const u32a *row = (const u32a *)(src + (size_t)(src_y0 + dy) * stride);\
        for (int ox = 0; ox < ow; ox++) {                                      \
            const u32a *px = row + (size_t)ox * (N);                           \
            uint32_t se = 0, so = 0;                                           \
            for (int dx = 0; dx < (N); dx++) {                                 \
                uint32_t v = px[dx];                                           \
                se += v & SWAR_LANES;                                          \
                so += (v >> 8) & SWAR_LANES;                                   \
            }                                                                  \
            e[ox] += se; o[ox] += so;                                          \
        }                                                                      \
    }

static inline int swar_channel(uint32_t e, uint32_t o, int byte) {
    uint32_t w = (byte & 1) ? o : e;
    return (int)((w >> ((byte >> 1) * 16)) & 0xFFFF);
}

#ifdef __SSE2__
__attribute__((target("avx2")))
static inline __m256i bgra_box2(const unsigned char *top, const unsigned char *bottom,
                               __m256i pairs, __m256i ones) {
    const __m256i a = _mm256_loadu_si256((const __m256i *)top);
    const __m256i b = _mm256_loadu_si256((const __m256i *)bottom);
    const __m256i horizontal_a = _mm256_maddubs_epi16(_mm256_shuffle_epi8(a, pairs), ones);
    const __m256i horizontal_b = _mm256_maddubs_epi16(_mm256_shuffle_epi8(b, pairs), ones);
    return _mm256_srli_epi16(_mm256_add_epi16(horizontal_a, horizontal_b), 2);
}

__attribute__((target("avx2")))
static int scaled_bgra_row_means2_avx2(const unsigned char *top, const unsigned char *bottom,
                                       int width, unsigned char *means) {
    // Put adjacent pixels' matching channels together, with zero as the fourth byte.
    const __m256i pairs = _mm256_broadcastsi128_si256(
        _mm_setr_epi8(0, 4, 1, 5, 2, 6, -1, -1, 8, 12, 9, 13, 10, 14, -1, -1));
    const __m256i ones = _mm256_set1_epi8(1);
    int x = 0;
    for (; x + 8 <= width; x += 8) {
        const size_t offset = (size_t)x * 8;
        const __m256i first = bgra_box2(top + offset, bottom + offset, pairs, ones);
        const __m256i second = bgra_box2(top + offset + 32, bottom + offset + 32, pairs, ones);
        const __m256i packed = _mm256_packus_epi16(first, second);
        // Packing interleaves the halves of the two vectors.
        const __m256i ordered = _mm256_permute4x64_epi64(packed, _MM_SHUFFLE(3, 1, 2, 0));
        _mm256_storeu_si256((__m256i *)(means + (size_t)x * 4), ordered);
    }
    return x;
}
#endif

static inline void scaled_row_means2(const unsigned char *restrict src, int stride, int ow,
                                     int src_y0, int ob, int og, int or_,
                                     unsigned char *restrict acc) {
    const u32a *row0 = (const u32a *)(src + (size_t)src_y0 * stride);
    const u32a *row1 = (const u32a *)(src + (size_t)(src_y0 + 1) * stride);
    /* Each lane holds at most 4 * 255. Finish both source rows before
       moving to the next output pixel, so the sums stay in registers. */
    for (int x = 0; x < ow; x++) {
        uint32_t a = row0[2 * x], b = row0[2 * x + 1];
        uint32_t c = row1[2 * x], d = row1[2 * x + 1];
        uint32_t e = (a & SWAR_LANES) + (b & SWAR_LANES) + (c & SWAR_LANES) + (d & SWAR_LANES);
        uint32_t o = ((a >> 8) & SWAR_LANES) + ((b >> 8) & SWAR_LANES)
            + ((c >> 8) & SWAR_LANES) + ((d >> 8) & SWAR_LANES);
        acc[4 * x] = swar_channel(e, o, ob) / 4;
        acc[4 * x + 1] = swar_channel(e, o, og) / 4;
        acc[4 * x + 2] = swar_channel(e, o, or_) / 4;
        acc[4 * x + 3] = 0;
    }
}

#define MEAN_MAX_OW 4096
static inline void scaled_row_means(const unsigned char *src, int stride, int ow,
                                    int n, int src_y0, int ob, int og, int or_,
                                    unsigned char *acc) {
    if (n == 2) {
#ifdef __SSE2__
        if (ob == 0 && og == 1 && or_ == 2 && ow >= 8 && __builtin_cpu_supports("avx2")) {
            const unsigned char *top = src + (size_t)src_y0 * stride;
            const int covered = scaled_bgra_row_means2_avx2(top, top + stride, ow, acc);
            if (covered < ow)
                scaled_row_means2(src + (size_t)covered * 8, stride, ow - covered,
                                  src_y0, 0, 1, 2, acc + (size_t)covered * 4);
            return;
        }
#endif
        scaled_row_means2(src, stride, ow, src_y0, ob, og, or_, acc);
        return;
    }
    uint32_t e[MEAN_MAX_OW], o[MEAN_MAX_OW];
    memset(e, 0, (size_t)ow * sizeof(uint32_t));
    memset(o, 0, (size_t)ow * sizeof(uint32_t));
    switch (n) {
    case 3: SWAR_ROWS(3) break;
    case 4: SWAR_ROWS(4) break;
    default: SWAR_ROWS(n) break;
    }
    const int inv = n * n;
    switch (n) {
    case 3:
        for (int ox = 0; ox < ow; ox++) {
            acc[ox*4]   = swar_channel(e[ox], o[ox], ob) / 9;
            acc[ox*4+1] = swar_channel(e[ox], o[ox], og) / 9;
            acc[ox*4+2] = swar_channel(e[ox], o[ox], or_) / 9;
            acc[ox*4+3] = 0;
        }
        break;
    case 4:
        for (int ox = 0; ox < ow; ox++) {
            acc[ox*4]   = swar_channel(e[ox], o[ox], ob) / 16;
            acc[ox*4+1] = swar_channel(e[ox], o[ox], og) / 16;
            acc[ox*4+2] = swar_channel(e[ox], o[ox], or_) / 16;
            acc[ox*4+3] = 0;
        }
        break;
    default:
        for (int ox = 0; ox < ow; ox++) {
            acc[ox*4]   = swar_channel(e[ox], o[ox], ob) / inv;
            acc[ox*4+1] = swar_channel(e[ox], o[ox], og) / inv;
            acc[ox*4+2] = swar_channel(e[ox], o[ox], or_) / inv;
            acc[ox*4+3] = 0;
        }
    }
}

/* Means are 0..255. Packed B,G,R,0 rows reuse the native conversion and need
   one third of the scratch space of three int channels per pixel. */
static __thread unsigned char t_mean0[MEAN_MAX_OW * 4];
static __thread unsigned char t_mean1[MEAN_MAX_OW * 4];

#ifdef __SSE2__
__attribute__((target("avx2")))
static inline __m256i bgra_channel(__m256i first, __m256i second, int byte) {
    const __m256i indices = _mm256_broadcastsi128_si256(
        _mm_setr_epi8(byte, -1, byte + 4, -1, byte + 8, -1, byte + 12, -1,
                      -1, -1, -1, -1, -1, -1, -1, -1));
    return _mm256_unpacklo_epi64(_mm256_shuffle_epi8(first, indices), _mm256_shuffle_epi8(second, indices));
}

__attribute__((target("avx2")))
static inline __m256i bgra_luma(__m256i r, __m256i g, __m256i b) {
    __m256i y = _mm256_add_epi16(_mm256_mullo_epi16(r, _mm256_set1_epi16(47)),
                             _mm256_mullo_epi16(g, _mm256_set1_epi16(157)));
    y = _mm256_add_epi16(y, _mm256_slli_epi16(b, 4));
    y = _mm256_srli_epi16(_mm256_add_epi16(y, _mm256_set1_epi16(128)), 8);
    return _mm256_add_epi16(y, _mm256_set1_epi16(16));
}

__attribute__((target("avx2")))
static inline __m256i bgra_chroma_mean(__m256i top, __m256i bottom) {
    const __m256i sum = _mm256_madd_epi16(_mm256_add_epi16(top, bottom), _mm256_set1_epi16(1));
    return _mm256_packs_epi32(_mm256_srli_epi32(sum, 2), _mm256_setzero_si256());
}

__attribute__((target("avx2")))
static inline __m128i bgra_pack_row(__m256i pixels) {
    // AVX2 shuffles separately within each 128-bit lane. Restore column order.
    const __m256i order = _mm256_setr_epi32(0, 4, 1, 5, 0, 0, 0, 0);
    const __m256i packed = _mm256_packus_epi16(pixels, _mm256_setzero_si256());
    return _mm256_castsi256_si128(_mm256_permutevar8x32_epi32(packed, order));
}

/* A vector covers 16 columns and produces eight interleaved chroma pairs.
   The unsigned luma and biased chroma sums fit in 16 bits before shifting. */
__attribute__((target("avx2")))
static int convert_bgra_rows_avx2(const unsigned char *row0, const unsigned char *row1,
                                   unsigned char *yo0, unsigned char *yo1, unsigned char *uv,
                                   int w, unsigned char *ref0, unsigned char *ref1) {
    const __m256i chroma_center = _mm256_set1_epi16(INT16_MIN + 128); /* unsigned 32896 */
    const __m256i chroma_scale = _mm256_set1_epi16(112);
    int x = 0;
    for (; x + 16 <= w; x += 16) {
        const size_t offset = (size_t)x * 4;
        const __m256i top_left = _mm256_loadu_si256((const __m256i_u *)(row0 + offset));
        const __m256i top_right = _mm256_loadu_si256((const __m256i_u *)(row0 + offset + 32));
        const __m256i bottom_left = _mm256_loadu_si256((const __m256i_u *)(row1 + offset));
        const __m256i bottom_right = _mm256_loadu_si256((const __m256i_u *)(row1 + offset + 32));
        const __m256i r0 = bgra_channel(top_left, top_right, 2);
        const __m256i g0 = bgra_channel(top_left, top_right, 1);
        const __m256i b0 = bgra_channel(top_left, top_right, 0);
        const __m256i r1 = bgra_channel(bottom_left, bottom_right, 2);
        const __m256i g1 = bgra_channel(bottom_left, bottom_right, 1);
        const __m256i b1 = bgra_channel(bottom_left, bottom_right, 0);
        const __m256i y0 = bgra_luma(r0, g0, b0);
        const __m256i y1 = bgra_luma(r1, g1, b1);
        _mm_storeu_si128((__m128i_u *)(yo0 + x), bgra_pack_row(y0));
        _mm_storeu_si128((__m128i_u *)(yo1 + x), bgra_pack_row(y1));

        const __m256i avg_g = bgra_chroma_mean(g0, g1);
        const __m256i red = _mm256_sub_epi16(bgra_chroma_mean(r0, r1), avg_g);
        const __m256i blue = _mm256_sub_epi16(bgra_chroma_mean(b0, b1), avg_g);
        __m256i cb = _mm256_sub_epi16(_mm256_mullo_epi16(blue, chroma_scale),
                                  _mm256_mullo_epi16(red, _mm256_set1_epi16(25)));
        __m256i cr = _mm256_sub_epi16(_mm256_mullo_epi16(red, chroma_scale),
                                  _mm256_mullo_epi16(blue, _mm256_set1_epi16(10)));
        cb = _mm256_srli_epi16(_mm256_add_epi16(cb, chroma_center), 8);
        cr = _mm256_srli_epi16(_mm256_add_epi16(cr, chroma_center), 8);
        _mm_storeu_si128((__m128i_u *)(uv + x), bgra_pack_row(_mm256_unpacklo_epi16(cb, cr)));

        if (ref0) {
            _mm256_storeu_si256((__m256i_u *)(ref0 + offset), top_left);
            _mm256_storeu_si256((__m256i_u *)(ref0 + offset + 32), top_right);
            _mm256_storeu_si256((__m256i_u *)(ref1 + offset), bottom_left);
            _mm256_storeu_si256((__m256i_u *)(ref1 + offset + 32), bottom_right);
        }
    }
    return x;
}
#endif

static inline void convert_rows(const unsigned char *row0, const unsigned char *row1,
                                unsigned char *yo0, unsigned char *yo1,
                                unsigned char *uv, int w, int or_, int og, int ob,
                                unsigned char *restrict ref0, unsigned char *restrict ref1) {
    const int chroma_center = (128 << 8) + 128;
    int x = 0;
#ifdef __SSE2__
    if (w >= 16 && or_ == 2 && og == 1 && ob == 0 && __builtin_cpu_supports("avx2"))
        x = convert_bgra_rows_avx2(row0, row1, yo0, yo1, uv, w, ref0, ref1);
#endif
    /* Source and NV12 planes never overlap; iterations own disjoint pixels. */
    #pragma GCC ivdep
    for (; x < w; x += 2) {
        const unsigned char *p;
        int b, g, r, sb, sg, sr;
        p = row0 + (size_t)x * 4;       b = p[ob]; g = p[og]; r = p[or_];
        yo0[x]   = (unsigned char)(((47*r + 157*g + 16*b + 128) >> 8) + 16);
        sb = b; sg = g; sr = r;
        p = row0 + (size_t)(x+1) * 4;   b = p[ob]; g = p[og]; r = p[or_];
        yo0[x+1] = (unsigned char)(((47*r + 157*g + 16*b + 128) >> 8) + 16);
        sb += b; sg += g; sr += r;
        p = row1 + (size_t)x * 4;       b = p[ob]; g = p[og]; r = p[or_];
        yo1[x]   = (unsigned char)(((47*r + 157*g + 16*b + 128) >> 8) + 16);
        sb += b; sg += g; sr += r;
        p = row1 + (size_t)(x+1) * 4;   b = p[ob]; g = p[og]; r = p[or_];
        yo1[x+1] = (unsigned char)(((47*r + 157*g + 16*b + 128) >> 8) + 16);
        sb += b; sg += g; sr += r;
        int ar = sr >> 2, ag = sg >> 2, ab = sb >> 2;
        int red_minus_green = ar - ag;
        int blue_minus_green = ab - ag;
        /* Sharing the differences keeps the original BT.709 coefficients.
           The biased sums are positive and shift into the range 16..240. */
        uv[x] = (unsigned char)((chroma_center + 112 * blue_minus_green - 25 * red_minus_green) >> 8);
        uv[x + 1] = (unsigned char)((chroma_center + 112 * red_minus_green - 10 * blue_minus_green) >> 8);
        if (ref0) {
            memcpy(ref0 + (size_t)x * 4, row0 + (size_t)x * 4, 8);
            memcpy(ref1 + (size_t)x * 4, row1 + (size_t)x * 4, 8);
        }
    }
}

static inline void convert_strip_scaled(const conv_job_t *j) {
    const int n = j->scale, stride = j->stride, ow = j->ow;
    const int or_ = g_off_r, og = g_off_g, ob = g_off_b;
    if (ow > MEAN_MAX_OW) return;           /* mode checks keep it below this */
    for (int cy = j->cy0; cy < j->cy1; cy++) {
        if (!row_is_dirty(j->dirty, cy))
            continue;
        snapshot_source_rows(j, cy);
        unsigned char *yo0 = j->ydst + (size_t)(cy * 2) * ow;
        unsigned char *yo1 = yo0 + ow;
        unsigned char *uv  = j->uvdst + (size_t)cy * ow;
        /* The two output luma rows this chroma row covers. */
        scaled_row_means(j->src, stride, ow, n, (cy * 2) * n, ob, og, or_, t_mean0);
        scaled_row_means(j->src, stride, ow, n, (cy * 2 + 1) * n, ob, og, or_, t_mean1);
        convert_rows(t_mean0, t_mean1, yo0, yo1, uv, ow, 2, 1, 0, NULL, NULL);
    }
}

static inline void convert_strip_layout(const conv_job_t *j, int or_, int og, int ob) {
    const int ow = j->ow, stride = j->stride;
    for (int cy = j->cy0; cy < j->cy1; cy++) {
        if (!row_is_dirty(j->dirty, cy))
            continue;
        int y0 = cy * 2, y1 = y0 + 1;
        const unsigned char *row0 = j->src + (size_t)y0 * stride;
        const unsigned char *row1 = j->src + (size_t)y1 * stride;
        unsigned char *yo0 = j->ydst + (size_t)y0 * ow;
        unsigned char *yo1 = j->ydst + (size_t)y1 * ow;
        unsigned char *uv  = j->uvdst + (size_t)cy * ow;
        unsigned char *ref0 = g_reference_frame && g_mode_bpp == 4 && row_is_dirty(j->reference_dirty, cy)
            ? g_reference_frame + (size_t)y0 * stride : NULL;
        unsigned char *ref1 = ref0 ? ref0 + stride : NULL;
        convert_rows(row0, row1, yo0, yo1, uv, ow, or_, og, ob, ref0, ref1);
    }
}

static inline void convert_strip(const conv_job_t *j) {
    if (g_off_r == 2 && g_off_g == 1 && g_off_b == 0)
        convert_strip_layout(j, 2, 1, 0);
    else
        convert_strip_layout(j, g_off_r, g_off_g, g_off_b);
}

#define MAX_CONV_THREADS 8
static int g_conv_thread_limit = MAX_CONV_THREADS;
static int g_nthreads = 1;
static pthread_t g_pool[MAX_CONV_THREADS];
static conv_job_t g_jobs[MAX_CONV_THREADS];
static pthread_mutex_t g_pool_mtx = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_pool_go = PTHREAD_COND_INITIALIZER;
static pthread_cond_t g_pool_done = PTHREAD_COND_INITIALIZER;
static unsigned int g_pool_gen = 0; /* bumped to dispatch a frame */
static int g_pool_active = 0;    /* worker jobs still running this gen */
static int g_pool_next_job = 0;  /* next unclaimed job under g_pool_mtx */
static int g_pool_job_count = 0; /* zero uses each worker's fixed strip */
static int g_pool_shutdown = 0;

static void *conv_worker(void *arg) {
    int id = (int)(intptr_t)arg;
    unsigned int last_gen = 0;
    for (;;) {
        pthread_mutex_lock(&g_pool_mtx);
        while (!g_pool_shutdown && (g_pool_gen == last_gen
                || (g_pool_job_count && g_pool_next_job >= g_pool_job_count)))
            pthread_cond_wait(&g_pool_go, &g_pool_mtx);
        if (g_pool_shutdown) { pthread_mutex_unlock(&g_pool_mtx); break; }
        last_gen = g_pool_gen;
        const conv_job_t *job = &g_jobs[g_pool_job_count ? g_pool_next_job++ : id];
        pthread_mutex_unlock(&g_pool_mtx);

        if (job->scale > 1) convert_strip_scaled(job);
        else convert_strip(job);

        pthread_mutex_lock(&g_pool_mtx);
        if (--g_pool_active == 0)
            pthread_cond_signal(&g_pool_done);
        pthread_mutex_unlock(&g_pool_mtx);
    }
    return NULL;
}

static void conv_pool_init(void) {
    long n = sysconf(_SC_NPROCESSORS_ONLN);
    int threads = (int)(n - 2);             /* leave cores for ffmpeg/KWin */
    if (threads > g_conv_thread_limit) threads = g_conv_thread_limit;
    /* Worker threads handle jobs 1..n-1; the caller runs job 0 itself. */
    while (g_nthreads < threads) {
        int id = g_nthreads;
        int error = pthread_create(&g_pool[id], NULL, conv_worker, (void *)(intptr_t)id);
        if (error) {
            /* The conversion barrier can only wait for workers that started. */
            fprintf(stderr, "[evdi-helper] Could not start conversion worker %d: %s\n", id, strerror(error));
            break;
        }
        g_nthreads++;
    }
    fprintf(stderr, "[evdi-helper] NV12 conversion using %d thread(s)\n", g_nthreads);
}

static int count_dirty_rows(const unsigned char *dirty, int rows) {
    if (!dirty) return rows;
    const int full_bytes = rows / 8;
    int total = 0, byte = 0;
    for (; byte + 8 <= full_bytes; byte += 8) {
        uint64_t word;
        memcpy(&word, dirty + byte, sizeof(word));
        total += __builtin_popcountll(word);
    }
    for (; byte < full_bytes; byte++)
        total += __builtin_popcount((unsigned int)dirty[byte]);
    if (rows % 8)
        total += __builtin_popcount(dirty[byte] & ((1u << (rows % 8)) - 1));
    return total;
}

/* Exclusive end of a nonempty mask, ignoring padding in its last byte. */
static int dirty_rows_end(const unsigned char *dirty, int rows) {
    int byte = (rows - 1) / 8;
    unsigned int bits = dirty[byte];
    if (rows % 8) bits &= (1u << (rows % 8)) - 1;
    while (!bits) bits = dirty[--byte];
    return byte * 8 + (int)(sizeof(bits) * CHAR_BIT) - __builtin_clz(bits);
}

static void bgra_to_nv12(const unsigned char *src, unsigned char *dst,
                         const unsigned char *dirty, const unsigned char *reference_dirty) {
    int ch = g_out_h / 2;
    int rows = g_nthreads > 1 ? count_dirty_rows(dirty, ch) : ch;
    int cy0 = 0, end = ch;
    if (dirty && (g_nthreads == 1 || rows < ch)) {
        cy0 = next_mask_row(dirty, 0, ch, true);
        if (cy0 == ch)
            return;
        end = rows == 1 ? cy0 + 1 : dirty_rows_end(dirty, ch);
    }
    /* Each dirty chroma row covers two output rows of scale-by-scale
       source blocks. Use a smaller local budget when averaging those blocks. */
    const size_t work = (size_t)rows * 2 * g_out_w * g_scale * g_scale;
    const size_t local_budget = g_scale > 1 ? 64 * 1024 : 256 * 1024;
    int threads = 1;
    if (g_nthreads > 1 && work > local_budget) {
        size_t wanted = g_scale > 1 ? 1 + (work - 1) / local_budget : (size_t)g_nthreads;
        threads = wanted < (size_t)g_nthreads ? (int)wanted : g_nthreads;
        if (threads > rows) threads = rows;
    }
    unsigned char *ydst = dst;
    unsigned char *uvdst = dst + (size_t)g_out_w * g_out_h;
    for (int i = 0; i < threads; i++) {
        int cy1 = end * (i + 1) / threads;
        if (i + 1 < threads && rows < ch) {
            /* Dirty rows can cluster in one equal-height strip. Give each
               job a share of the actual work while keeping its rows contiguous. */
            int quota = rows / threads + (i < rows % threads);
            cy1 = cy0;
            while (quota > 0) {
                quota -= row_is_dirty(dirty, cy1);
                cy1++;
            }
        }
        g_jobs[i] = (conv_job_t){ src, ydst, uvdst, g_mode_h, g_mode_stride,
                                  g_out_w, g_out_h, g_scale, cy0, cy1, dirty, reference_dirty };
        cy0 = cy1;
    }
    if (threads > 1) {
        pthread_mutex_lock(&g_pool_mtx);
        g_pool_active = threads - 1;
        g_pool_next_job = 1;    /* the caller handles the first strip */
        /* Reuse each worker's cached strip when dispatching the whole pool. */
        g_pool_job_count = threads == g_nthreads ? 0 : threads;
        g_pool_gen++;
        if (threads == g_nthreads)
            pthread_cond_broadcast(&g_pool_go);
        else
            for (int i = 1; i < threads; i++) pthread_cond_signal(&g_pool_go);
        pthread_mutex_unlock(&g_pool_mtx);
    }
    if (g_jobs[0].scale > 1) convert_strip_scaled(&g_jobs[0]);
    else convert_strip(&g_jobs[0]);   /* caller does its own strip */
    if (threads > 1) {
        pthread_mutex_lock(&g_pool_mtx);
        while (g_pool_active > 0)
            pthread_cond_wait(&g_pool_done, &g_pool_mtx);
        pthread_mutex_unlock(&g_pool_mtx);
    }
}

static void mark_all_dirty(void) {
    if (!g_dirty_fill) return;
    memset(g_dirty_fill,   0xFF, (size_t)g_dirty_bytes);
    memset(g_dirty_latest, 0xFF, (size_t)g_dirty_bytes);
    memset(g_dirty_write,  0xFF, (size_t)g_dirty_bytes);
}

/* Record damaged chroma rows into every buffer's mask: each of them now lacks
   this content until it is individually reconverted. */
static void mark_damage(const struct evdi_rect *rects, int n) {
    if (!g_dirty_fill || g_chroma_rows <= 0) return;
    for (int i = 0; i < n; i++) {
        int y0 = rects[i].y1, y1 = rects[i].y2;
        if (y1 < y0) { int t = y0; y0 = y1; y1 = t; }
        /* Source rows map onto output chroma rows through the scale: one
           chroma row covers 2*scale source rows. */
        int div = 2 * g_scale;
        int c0 = y0 / div, c1 = (y1 + div - 1) / div;
        if (c0 < 0) c0 = 0;
        if (c1 > g_chroma_rows) c1 = g_chroma_rows;
        for (int cy = c0; cy < c1; cy++) {
            unsigned char bit = (unsigned char)(1u << (cy & 7));
            g_dirty_fill[cy >> 3]   |= bit;
            g_dirty_latest[cy >> 3] |= bit;
            g_dirty_write[cy >> 3]  |= bit;
        }
    }
}

/* Compare RGB exactly, ignoring stride padding and the channel the converter
   does not read. Keep grabbing/acknowledging EVDI updates even when this says
   nothing changed: delaying those grabs can stall compositor progress. */
static inline uint32_t rgb_block_difference(const u32a *src, const u32a *ref) {
    uint32_t difference = 0;
    for (int i = 0; i < 16; i++)
        difference |= src[i] ^ ref[i];
    return difference;
}

struct rgb_row_hints {
    int recent;
    int earlier;
};

static inline bool rgb_block_changed_at(const u32a *src, const u32a *ref,
                                        int width, uint32_t mask, int offset) {
    return offset >= 0 && offset <= width - 16
        && (rgb_block_difference(src + offset, ref + offset) & mask);
}

static inline bool rgb_row_matches_hint(const u32a *src, const u32a *ref,
                                        int width, uint32_t mask, const struct rgb_row_hints *hints) {
    /* Keep both discoveries in place on hits. Alternating changes then
       reach either block without exchanging their order on every row. */
    return (width > 0 && ((src[0] ^ ref[0]) & mask))
        || rgb_block_changed_at(src, ref, width, mask, hints->recent)
        || rgb_block_changed_at(src, ref, width, mask, hints->earlier);
}

static inline int rgb_row_changed(const u32a *src, const u32a *ref,
                                   int width, uint32_t mask, struct rgb_row_hints *hints) {
    if (rgb_row_matches_hint(src, ref, width, mask, hints)) return 1;
    /* A byte comparison has already found a difference. Probe the end of
       the row before scanning so right-edge changes don't make us reread it. */
    if (width >= 16) {
        width -= 16;
        if (width != hints->recent && width != hints->earlier
                && (rgb_block_difference(src + width, ref + width) & mask)) {
            hints->earlier = hints->recent;
            hints->recent = width;
            return 1;
        }
    }
    int x = 0;
    for (; x + 16 <= width; x += 16) {
        if (rgb_block_difference(src + x, ref + x) & mask) {
            hints->earlier = hints->recent;
            hints->recent = x;
            return 1;
        }
    }
    for (; x < width; x++)
        if ((src[x] ^ ref[x]) & mask) return 1;
    return 0;
}

static int framebuffer_changed(unsigned char *changed_rows) {
    if (!g_reference_frame || g_mode_bpp != 4)
        return 1;  /* allocation failure/unsupported layout: keep streaming */

    if (!g_reference_valid) return 1;

    unsigned char channels[4] = {0};
    channels[g_off_r] = channels[g_off_g] = channels[g_off_b] = 0xff;
    uint32_t mask;
    memcpy(&mask, channels, sizeof(mask));
    memset(changed_rows, 0, (size_t)g_dirty_bytes);
    int changed = 0;
    struct rgb_row_hints hints = { .recent = -1, .earlier = -1 };
    int previous_row = -1;
    int width = g_out_w * g_scale;
    if (width > g_mode_w) width = g_mode_w;
    for (int cy = 0; cy < g_chroma_rows; cy++) {
        int y0 = cy * 2 * g_scale, y1 = y0 + 2 * g_scale;
        if (y1 > g_mode_h) y1 = g_mode_h;
        int row_changed = 0;
        /* Motion often continues in the same part of the next chroma row.
           A masked RGB hit is sufficient to mark the whole group. */
        if (previous_row >= 0 && y0 + previous_row < y1) {
            size_t offset = (size_t)(y0 + previous_row) * g_mode_stride;
            const u32a *src = (const u32a *)(g_framebuffer + offset);
            const u32a *ref = (const u32a *)(g_reference_frame + offset);
            row_changed = rgb_row_matches_hint(src, ref, width, mask, &hints);
        }
        for (int y = y0; y < y1 && !row_changed; y++) {
            const u32a *src = (const u32a *)(g_framebuffer + (size_t)y * g_mode_stride);
            const u32a *ref = (const u32a *)(g_reference_frame + (size_t)y * g_mode_stride);
            if (memcmp(src, ref, (size_t)width * 4) == 0)
                continue;
            int previous_hint = hints.recent;
            row_changed = rgb_row_changed(src, ref, width, mask, &hints);
            /* A newly discovered column still needs to recur before it is
               worth probing its row ahead of the full comparison. */
            if (row_changed) previous_row = hints.recent == previous_hint ? y - y0 : -1;
        }
        if (!row_changed) {
            previous_row = -1;
            continue;
        }
        changed = 1;
        changed_rows[cy >> 3] |= (unsigned char)(1u << (cy & 7));
    }
    return changed;
}

static void update_fill(const unsigned char *changed_rows) {
    unsigned char stale[g_dirty_bytes];
    unsigned int any_stale = 0;
    pthread_mutex_lock(&g_swap_mutex);
    const unsigned char *previous = latest_frame_locked();
    for (int i = 0; i < g_dirty_bytes; i++) {
        stale[i] = g_dirty_fill[i] & ~changed_rows[i];
        any_stale |= stale[i];
        g_dirty_fill[i]   |= changed_rows[i];
        g_dirty_latest[i] |= changed_rows[i];
        g_dirty_write[i]  |= changed_rows[i];
    }
    pthread_mutex_unlock(&g_swap_mutex);

    /* The capture thread owns mode changes and writes only the fill buffer.
       The writer can move the previous frame but its pixels stay immutable
       until capture next rotates that buffer into the fill position. */
    if (previous && any_stale)
        copy_nv12_rows(g_fill, previous, (size_t)g_out_w, g_out_h, stale);
    bgra_to_nv12(g_framebuffer, g_fill, previous ? changed_rows : g_dirty_fill, changed_rows);
}

static void notify_writer(void) {
    notify_event(g_writer_event);
}

static void stop_writer(void) {
    g_running = 0;
    pthread_mutex_lock(&g_swap_mutex);
    notify_writer();
    notify_event(g_capture_rebind_event);
    pthread_mutex_unlock(&g_swap_mutex);
}

static bool equal_capture_rows(const unsigned char *current, const unsigned char *previous,
                               size_t width, size_t luma_bytes, int first, int rows) {
    const size_t row = width * first;
    const size_t bytes = width * rows;
    return memcmp(current + 2 * row, previous + 2 * row, 2 * bytes) == 0
        && memcmp(current + luma_bytes + row, previous + luma_bytes + row, bytes) == 0;
}

/* With g_swap_mutex held, unchanged rows are shared in content by the last
   written and latest complete pictures. The writer's mask travels with its
   buffer and includes every change after selection, even an in-flight grab.
   Compare the marked rows exactly: a change may revert or quantize away. */
static int first_changed_capture_row(void) {
    const size_t width = (size_t)g_out_w;
    const size_t luma_bytes = width * g_out_h;
    const int rows = g_chroma_rows;
    for (int cy = next_mask_row(g_dirty_write, 0, rows, true); cy < rows;
            cy = next_mask_row(g_dirty_write, cy + 1, rows, true)) {
        if (!equal_capture_rows(g_latest, g_write, width, luma_bytes, cy, 1))
            return cy;
    }
    return rows;
}

/* Commit the preview mask and readiness under g_swap_mutex. A preview of
   the old frame must never acknowledge changes still being converted. */
static void preview_commit_frame(const unsigned char *converted_rows) {
    const bool first_source = !g_preview_source_ready;
    g_preview_source_ready = 1;
    if (!g_preview_fifo_path || !atomic_load(&g_preview_reader)) return;
    if (g_preview_dirty_rows && converted_rows) {
        for (int i = 0; i < g_dirty_bytes; i++)
            g_preview_dirty_rows[i] |= converted_rows[i];
    }
    /* A pending snapshot already has a wake or a pacing deadline. The
       sampler clears its flag under this same lock. First desktop pixels
       must also wake a reader that armed the preview before the first grab. */
    if (first_source || !atomic_load(&g_preview_dirty)) {
        atomic_store(&g_preview_dirty, 1);
        notify_event(g_preview_event);
    }
}

/* Convert the stride-padded BGRA framebuffer into the NV12 fill buffer.
   A zero timestamp marks the initialized pixels before the first grab. */
static void publish_frame(long long grab_us) {
    if (!g_buffers_ready || !g_framebuffer)
        return;
    bool first_capture = grab_us > 0 && !g_preview_source_ready;
    unsigned char changed_rows[g_dirty_bytes];
    const bool reference_ready = g_reference_valid && g_reference_frame && g_mode_bpp == 4;
    if (!framebuffer_changed(changed_rows)) {
        /* A real desktop can have the same pixels as the mode seed. */
        if (first_capture) {
            pthread_mutex_lock(&g_swap_mutex);
            if (g_latest_valid && !g_latest_grab_us) {
                g_latest_grab_us = grab_us;
                notify_writer();
            }
            preview_commit_frame(NULL);
            pthread_mutex_unlock(&g_swap_mutex);
        }
        return;  /* writer retains the last frame and its normal idle keepalive */
    }

    if (reference_ready)
        update_fill(changed_rows);
    else
        bgra_to_nv12(g_framebuffer, g_fill, g_dirty_fill, NULL);
    g_reference_valid = g_reference_frame && g_mode_bpp == 4;

    pthread_mutex_lock(&g_swap_mutex);
    unsigned char *tmp = g_latest;
    g_latest = g_fill;
    g_fill = tmp;
    /* The masks describe the buffers, so they travel with them. */
    unsigned char *dtmp = g_dirty_latest;
    g_dirty_latest = g_dirty_fill;
    g_dirty_fill = dtmp;
    g_latest_grab_us = grab_us;
    // The preview already tracks changes across publications. Copying rows
    // into a rotated NV12 buffer needs no new preview work.
    if (grab_us) preview_commit_frame(reference_ready ? changed_rows : g_dirty_latest);
    memset(g_dirty_latest, 0, (size_t)g_dirty_bytes);
    if (!g_latest_valid || first_capture) {
        g_latest_valid = 1;
        notify_writer();
    }
    pthread_mutex_unlock(&g_swap_mutex);
}

static int g_buffer_registered = 0;

static unsigned char *allocate_reference_frame(size_t bytes) {
    const size_t huge_page = 2u << 20;
    const size_t whole_pages = bytes & ~(huge_page - 1);
    void *reference = NULL;
    /* Each RGB comparison reads the capture buffer and its reference.
       Favor huge pages for large references too, leaving the trailing
       partial page with the ordinary allocation policy. */
    if (whole_pages >= 4 * huge_page
            && posix_memalign(&reference, huge_page, bytes) == 0) {
        if (madvise(reference, whole_pages, MADV_HUGEPAGE) == 0)
            return reference;
        free(reference);
    }
    return malloc(bytes);
}

static void on_mode_changed(struct evdi_mode mode, void *user_data) {
    (void)user_data;
    const unsigned int refresh = mode.refresh_rate > 0 ? (unsigned int)mode.refresh_rate : 0;
    const unsigned int previous_refresh = atomic_exchange(&g_display_refresh, refresh);
    fprintf(stderr, "[evdi-helper] Mode: %dx%d@%dHz %dbpp fmt=0x%x\n",
            mode.width, mode.height, mode.refresh_rate,
            mode.bits_per_pixel, mode.pixel_format);
    printf("MODE_CHANGED %d %d %d\n", mode.width, mode.height, mode.refresh_rate);
    fflush(stdout);

    /* Before the "unchanged" early return below: a compositor can switch
       format without changing the size. Conversions are not running during a
       mode event, so the next frame simply uses the new order. */
    int pixel_order_changed = set_pixel_order(mode.pixel_format);

    int new_w = mode.width;
    int new_h = mode.height;
    int new_bpp = mode.bits_per_pixel / 8;
    if (new_bpp < 1) new_bpp = 4;

    /* Same geometry (KWin re-applying the mode)? Keep everything as-is.
       Re-registering on every event is what crashed libevdi before. */
    if (g_buffer_registered && new_w == g_mode_w && new_h == g_mode_h
            && new_bpp == g_mode_bpp) {
        if (pixel_order_changed || previous_refresh != refresh) {
            pthread_mutex_lock(&g_swap_mutex);
            if (pixel_order_changed) {
                g_reference_valid = 0;
                mark_all_dirty();
            }
            if (previous_refresh != refresh) notify_writer();
            pthread_mutex_unlock(&g_swap_mutex);
        }
        fprintf(stderr, "[evdi-helper] Mode unchanged, keeping buffer\n");
        return;
    }

    g_reference_valid = 0;
    g_mode_w = new_w;
    g_mode_h = new_h;
    g_mode_bpp = new_bpp;

    int row_bytes = g_mode_w * g_mode_bpp;
    int aligned_stride = (row_bytes + 63) & ~63;  /* DRM buffers are 64-byte aligned */
    g_mode_stride = aligned_stride;
    g_fb_size = g_mode_stride * g_mode_h;

    pthread_mutex_lock(&g_swap_mutex);
    g_latest_valid = 0;
    g_preview_source_ready = 0;
    g_preview_in_flight = NULL;
    g_buffers_ready = 0;
    g_mode_generation++;
    pthread_mutex_unlock(&g_swap_mutex);

    /* The kernel must drop its reference to the old framebuffer BEFORE we
       free it — freeing first is a use-after-free during a pending grab. */
    if (g_buffer_registered) {
        evdi_unregister_buffer(g_handle, 0);
        g_buffer_registered = 0;
    }

    free(g_framebuffer);
    free(g_reference_frame);
    g_reference_frame = allocate_reference_frame((size_t)g_fb_size);
    /* The kernel copies the damaged part of the scanout buffer into this
       on every grab — the whole 22 MB when the compositor reports full
       damage, which KWin does for this output. That copy is a large share
       of the capture cycle (measured 4-7 ms at 2960x1848), and copy_to_user
       into ordinary 4 KiB pages pays a TLB miss every page. Ask for
       transparent huge pages before the mode seed below touches the memory,
       so the copies run over already faulted-in 2 MiB mappings. */
    {
        size_t huge = 2u << 20;
        size_t len = ((size_t)g_fb_size + huge - 1) / huge * huge;
        void *p = NULL;
        if (posix_memalign(&p, huge, len) == 0 && p) {
            madvise(p, len, MADV_HUGEPAGE);
            g_framebuffer = p;
        } else {
            g_framebuffer = malloc(g_fb_size);
        }
    }

    /* Stream dimensions: source divided by the scale, forced even because
       NV12 chroma covers 2x2 luma samples. */
    g_out_w = (g_mode_w / g_scale) & ~1;
    g_out_h = (g_mode_h / g_scale) & ~1;
    if (g_out_w < 2) g_out_w = 2;
    if (g_out_h < 2) g_out_h = 2;

    /* Packed buffers hold NV12 (Y plane + half-size interleaved CbCr). */
    g_packed_size = g_out_w * g_out_h * 3 / 2;
    int preview_w, preview_h;
    preview_dimensions(g_out_w, g_out_h, &preview_w, &preview_h);
    pthread_mutex_lock(&g_preview_mutex);
    g_preview_w = preview_w;
    g_preview_h = preview_h;
    atomic_fetch_add(&g_preview_generation, 1);
    notify_event(g_preview_event);
    pthread_mutex_unlock(&g_preview_mutex);
    free(g_fill);   g_fill = malloc(g_packed_size);
    free(g_latest); g_latest = malloc(g_packed_size);
    free(g_write);  g_write = malloc(g_packed_size);

    /* Fresh buffers hold nothing, so every row is stale in all of them. */
    g_chroma_rows = g_out_h / 2;
    g_dirty_bytes = (g_chroma_rows + 7) / 8;
    free(g_dirty_fill);   g_dirty_fill   = malloc((size_t)g_dirty_bytes);
    free(g_dirty_latest); g_dirty_latest = malloc((size_t)g_dirty_bytes);
    free(g_dirty_write);  g_dirty_write  = malloc((size_t)g_dirty_bytes);
    free(g_preview_dirty_rows);
    g_preview_dirty_rows = g_preview_fifo_path ? calloc((size_t)g_dirty_bytes, 1) : NULL;
    if (g_dirty_fill && g_dirty_latest && g_dirty_write)
        mark_all_dirty();

    if (!g_framebuffer || !g_fill || !g_latest || !g_write
            || !g_dirty_fill || !g_dirty_latest || !g_dirty_write) {
        fprintf(stderr, "[evdi-helper] Failed to allocate framebuffers\n");
        g_have_mode = 0;
        return;
    }

    /* Initialize the registered buffer before the compositor copies pixels. */
    memset(g_framebuffer, 0x18, g_fb_size);

    struct evdi_buffer buf = {
        .id = 0,
        .buffer = g_framebuffer,
        .width = g_mode_w,
        .height = g_mode_h,
        .stride = g_mode_stride,
        .rects = NULL,
        .rect_count = 0,
    };
    evdi_register_buffer(g_handle, buf);
    g_buffer_registered = 1;

    printf("STREAM_SIZE %d %d\n", g_out_w, g_out_h);
    fflush(stdout);

    pthread_mutex_lock(&g_swap_mutex);
    g_buffers_ready = 1;
    notify_writer();
    notify_event(g_capture_rebind_event);
    pthread_mutex_unlock(&g_swap_mutex);
    publish_frame(0);

    g_have_mode = 1;
    /* A mode notification does not cancel the driver's outstanding request.
       Libevdi retains buffer id 0, which now names the new registered buffer. */
    fprintf(stderr, "[evdi-helper] Buffer 0 registered: %dx%d stride=%d (row_bytes=%d)\n",
            g_mode_w, g_mode_h, buf.stride, row_bytes);
}

static void request_update(long long now) {
    g_last_request_ms = now;
    if (g_capture_stats) g_req_us = now_us();
    if (evdi_request_update(g_handle, 0)) {
        if (g_capture_stats) g_immediate_n++;
        g_update_state = UPDATE_READY;
    } else {
        g_update_state = UPDATE_WAITING;
    }
}

static void grab_frame(bool rearm_after_grab) {
    struct evdi_rect rects[64];
    int num_rects = 64;
    const long long t0 = g_capture_stats ? now_us() : 0;
    evdi_grab_pixels(g_handle, rects, &num_rects);
    long long grab_us = now_us();
    /* The ioctl has copied the pixels and released the driver's flip. Start
       the next request while we compare and convert this frame. Even if the
       request returns ready immediately, the event loop owns the next grab.
       Empty or failed grabs retain the paced retry. */
    if (rearm_after_grab && num_rects > 0)
        request_update(now_ms());
    if (g_capture_stats) {
        g_grab_sum_us += grab_us - t0;
        g_grab_n++;
        if (num_rects <= 0) g_empty_n++;
        else g_grab_count++;
    }
    if (num_rects > 0) {
        /* Under the swap lock: the writer thread reassigns the mask pointers
           when it takes a frame, so touching them unlocked would race.
           If the driver returned more rectangles than we gave it room for,
           we cannot know what else changed — repaint everything. */
        if (!g_reference_frame || !g_reference_valid || g_mode_bpp != 4) {
            pthread_mutex_lock(&g_swap_mutex);
            if (num_rects >= (int)(sizeof(rects) / sizeof(rects[0])))
                mark_all_dirty();
            else
                mark_damage(rects, num_rects);
            pthread_mutex_unlock(&g_swap_mutex);
        }
        publish_frame(grab_us);
    }
}

static void grab_now(void) {
    grab_frame(false);
}

static void on_update_ready(int buffer_to_be_updated, void *user_data) {
    (void)user_data;
    (void)buffer_to_be_updated;
    if (g_update_state != UPDATE_WAITING)
        return;
    if (g_capture_stats) {
        g_wait_sum_us += now_us() - g_req_us;
        g_wait_n++;
    }
    g_update_state = UPDATE_IDLE;
    if (g_have_mode)
        grab_frame(g_pipeline);
}

static unsigned int stream_fps(void) {
    const unsigned int fps = atomic_load(&g_fps);
    const unsigned int refresh = atomic_load(&g_display_refresh);
    return refresh && refresh < fps ? refresh : fps;
}

static unsigned int capture_request_period_ms(void) {
    const unsigned int refresh = atomic_load(&g_display_refresh);
    /* A pending EVDI flip can hold up the whole Xorg desktop until we grab
       its pixels. The display mode governs that handshake. The FIFO writer
       independently limits how often the encoder receives a frame. */
    const unsigned int fps = g_pipeline && refresh ? (refresh > 240 ? 240 : refresh) : stream_fps();
    return 1000 / fps;
}

static bool capture_frame_if_ready(long long now) {
    if (g_update_state == UPDATE_IDLE && (now - g_last_request_ms) >= capture_request_period_ms())
        request_update(now);
    if (g_update_state != UPDATE_READY)
        return false;
    g_update_state = UPDATE_IDLE;
    grab_frame(g_pipeline);
    return true;
}

static void on_crtc_state(int state, void *user_data) {
    (void)user_data;
    fprintf(stderr, "[evdi-helper] CRTC state: %d\n", state);
}

static void on_cursor_set(struct evdi_cursor_set cursor_set, void *user_data) {
    (void)user_data;
    (void)cursor_set;
}

static void on_cursor_move(struct evdi_cursor_move cursor_move, void *user_data) {
    (void)user_data;
    (void)cursor_move;
}

/* (Re)open the capture FIFO without blocking forever: O_NONBLOCK open fails
   with ENXIO while no reader (ffmpeg) has the other end open. */
static bool same_fifo_inode(const struct stat *left, const struct stat *right) {
    return left->st_dev == right->st_dev && left->st_ino == right->st_ino;
}

static bool path_is_fifo_inode(const char *path, const struct stat *identity) {
    struct stat info;
    return lstat(path, &info) == 0 && S_ISFIFO(info.st_mode) && same_fifo_inode(&info, identity);
}

/* Retain the inode even after dropping the writer. O_PATH does not keep the
   writing end of a FIFO alive, so the interrupted reader still sees EOF. */
static int pin_capture_fifo(const struct stat *identity) {
    int fd = open(g_fifo_path, O_PATH | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0)
        return -1;
    struct stat pin;
    if (fstat(fd, &pin) < 0 || !S_ISFIFO(pin.st_mode) || !same_fifo_inode(&pin, identity)) {
        close(fd);
        return -1;
    }
    return fd;
}

static uint64_t capture_fifo_opened_ns(void) {
    struct timespec opened;
    if (clock_gettime(CLOCK_MONOTONIC, &opened) != 0)
        return 0;
    return (uint64_t)opened.tv_sec * 1000000000 + opened.tv_nsec;
}

/* A reader and writer must agree on protocol before their first byte. The
   host binds exactly one size alias to the current base inode. Opted-in
   helpers prefer the tagged alias but can follow a handover to a raw host. */
enum capture_fifo_format { CAPTURE_RAW, CAPTURE_REPEAT, CAPTURE_ROWS };

static int current_capture_alias(const char *const paths[], const struct stat *base) {
    int current = -1;
    for (int i = CAPTURE_RAW; i <= CAPTURE_ROWS; i++) {
        if (!path_is_fifo_inode(paths[i], base)) continue;
        if (current >= 0) return -2;
        current = i;
    }
    return current;
}

static int try_open_fifo(int width, int height, bool repeat_requested,
                         const struct stat *stalled, struct stat *identity,
                         enum capture_fifo_format *format, bool *waiting_for_link) {
    char raw_path[PATH_MAX], tagged_path[PATH_MAX], rows_path[PATH_MAX];
    const char *path = g_fifo_path;
    *format = CAPTURE_RAW;
    *waiting_for_link = false;
    if (width) {
        int len = snprintf(raw_path, sizeof(raw_path), "%s.%dx%d", path, width, height);
        if (len < 0 || (size_t)len >= sizeof(raw_path))
            return -1;
        path = raw_path;
        if (repeat_requested) {
            len = snprintf(tagged_path, sizeof(tagged_path), "%s%s", raw_path, FIFO_REPEAT_SUFFIX);
            if (len < 0 || (size_t)len >= sizeof(tagged_path))
                return -1;
            len = snprintf(rows_path, sizeof(rows_path), "%s%s", raw_path, FIFO_ROWS_SUFFIX);
            if (len < 0 || (size_t)len >= sizeof(rows_path))
                return -1;
            const char *const paths[] = { raw_path, tagged_path, rows_path };

            /* Re-evaluate once if an alias or the base rotates between the
               initial check and open. A valid tagged FIFO with no reader
               returns ENXIO and must not fall through to raw. */
            for (int attempt = 0; attempt < 2; attempt++) {
                struct stat base_info;
                if (lstat(g_fifo_path, &base_info) < 0 || !S_ISFIFO(base_info.st_mode))
                    return -1;
                int selected = current_capture_alias(paths, &base_info);
                if (selected == -2)
                    return -1; /* ambiguous names reach the same FIFO */
                if (selected < 0) {
                    *waiting_for_link = true;
                    return -1;
                }
                path = paths[selected];
                struct stat candidate;
                if (lstat(path, &candidate) < 0 || !S_ISFIFO(candidate.st_mode) ||
                        !same_fifo_inode(&candidate, &base_info))
                    continue;
                /* An interrupted encoder must never be attached to again. */
                if (stalled && same_fifo_inode(&candidate, stalled))
                    return -1;
                int fd = open(path, O_WRONLY | O_NONBLOCK | O_NOFOLLOW);
                if (fd < 0) {
                    if (errno == ENOENT)
                        continue;
                    return -1;
                }
                struct stat opened, current_base, current_path;
                if (fstat(fd, &opened) < 0 || !S_ISFIFO(opened.st_mode) ||
                        (stalled && same_fifo_inode(&opened, stalled)) ||
                        lstat(g_fifo_path, &current_base) < 0 ||
                        !S_ISFIFO(current_base.st_mode) || !same_fifo_inode(&opened, &current_base) ||
                        lstat(path, &current_path) < 0 || !same_fifo_inode(&opened, &current_path) ||
                        current_capture_alias(paths, &current_base) != selected) {
                    close(fd);
                    continue;
                }
                *identity = opened;
                *format = selected;
                const char *formats[] = { "", " (repeat-v1)", " (rows-v1)" };
                fprintf(stderr, "[evdi-helper] Capture FIFO opened%s\n", formats[selected]);
                return fd;
            }
            return -1;
        }
        struct stat base_info;
        if (lstat(g_fifo_path, &base_info) == 0 && S_ISFIFO(base_info.st_mode)
                && !path_is_fifo_inode(path, &base_info)) {
            *waiting_for_link = true;
            return -1;
        }
    }

    struct stat info;
    /* The old encoder may still have the partial frame open for reading.
       Wait for the capture manager to replace that inode. */
    if (stalled && lstat(path, &info) == 0 && same_fifo_inode(&info, stalled))
        return -1;
    /* O_NOFOLLOW: the path is in a private directory now, but a symlink
       planted there must still never redirect the screen into a file. */
    int fd = open(path, O_WRONLY | O_NONBLOCK | O_NOFOLLOW);
    if (fd < 0)
        return -1;
    if (fstat(fd, &info) < 0 || !S_ISFIFO(info.st_mode) ||
        (stalled && same_fifo_inode(&info, stalled))) {
        close(fd);
        return -1;
    }
    if (width) {
        struct stat current;
        /* A link left by an interrupted host must not reach an obsolete pipe. */
        if (lstat(g_fifo_path, &current) < 0 || !same_fifo_inode(&info, &current)) {
            close(fd);
            return -1;
        }
    }
    *identity = info;
    fprintf(stderr, "[evdi-helper] Capture FIFO opened\n");
    return fd;
}

static void wait_for_capture_reader(int *watch, bool waiting_for_link) {
    /* A reader with a blocking open can still need the periodic open
       attempt: IN_OPEN is emitted only after its open completes. When there
       is no alias yet, the host's hard link wakes the base inode watch. */
    const int timeout = *watch >= 0 && waiting_for_link
        ? (g_capture_rebind_event >= 0 ? -1 : 250) : 50;
    struct pollfd ready[] = {
        { .fd = *watch, .events = POLLIN },
        { .fd = g_capture_rebind_event, .events = POLLIN },
    };
    if (poll(ready, 2, timeout) <= 0) return;
    if (ready[1].revents & POLLIN) {
        eventfd_t count;
        (void)eventfd_read(g_capture_rebind_event, &count);
    }
    if (!ready[0].revents) return;

    _Alignas(struct inotify_event) unsigned char events[256];
    ssize_t size = read(*watch, events, sizeof(events));
    if (size < 0 && (errno == EAGAIN || errno == EINTR)
            && !(ready[0].revents & (POLLERR | POLLHUP | POLLNVAL)))
        return;
    bool invalidated = size <= 0 || (ready[0].revents & (POLLERR | POLLHUP | POLLNVAL));
    for (ssize_t offset = 0; offset < size;) {
        const struct inotify_event *event = (const struct inotify_event *)(events + offset);
        offset += sizeof(*event) + event->len;
        /* Rebind after an alias changes link count or the base inode moves. */
        invalidated |= (event->mask & (IN_ATTRIB | IN_MOVE_SELF | IN_DELETE_SELF
                                      | IN_Q_OVERFLOW | IN_IGNORED | IN_UNMOUNT)) != 0;
    }
    if (invalidated) {
        close(*watch);
        *watch = -1;
    }
}

/* Called with the swap mutex held. A running reader adds no poll events:
   POLLERR, even without POLLOUT requested, signals that it went away. */
static void wait_for_writer_event(long long ns, short fifo_events) {
    const long long ns_per_second = 1000000000LL;
    struct timespec delay = {
        .tv_sec = ns < 0 ? 0 : ns / ns_per_second,
        .tv_nsec = ns < 0 ? 0 : ns % ns_per_second,
    };
    struct pollfd fds[] = {
        { .fd = g_writer_event, .events = POLLIN },
        { .fd = g_capture_fifo_fd, .events = fifo_events },
    };
    pthread_mutex_unlock(&g_swap_mutex);
    if (ppoll(fds, 2, ns < 0 ? NULL : &delay, NULL) > 0) {
        if (fds[0].revents & POLLIN) {
            eventfd_t count;
            (void)eventfd_read(g_writer_event, &count);
        }
        if (fds[1].revents & (POLLERR | POLLHUP | POLLNVAL)) {
            close(g_capture_fifo_fd);
            g_capture_fifo_fd = -1;
        }
    }
    pthread_mutex_lock(&g_swap_mutex);
}

struct writer_stdout {
    int fd;
    bool is_pipe;
};

static struct writer_stdout open_writer_stdout(void) {
    struct writer_stdout output = { .fd = -1 };
    struct stat identity;
    if (fstat(STDOUT_FILENO, &identity) < 0 || !S_ISFIFO(identity.st_mode))
        return output;

    output.is_pipe = true;
    /* Reopen rather than dup: changing the flags on a duplicate would make
       the capture event loop's stdout nonblocking too. */
    int fd = open("/proc/self/fd/1", O_WRONLY | O_NONBLOCK | O_CLOEXEC);
    if (fd < 0)
        return output;
    struct stat reopened;
    if (fstat(fd, &reopened) < 0 || !S_ISFIFO(reopened.st_mode) ||
        reopened.st_dev != identity.st_dev || reopened.st_ino != identity.st_ino) {
        close(fd);
        return output;
    }
    output.fd = fd;
    return output;
}

static bool report_fifo_status(struct writer_stdout output, const char *status,
                               const struct stat *identity, uint64_t opened_ns) {
    char line[128];
    int length = opened_ns
        ? snprintf(line, sizeof(line), "%s_V2 %ju %ju %ju\n", status,
                   (uintmax_t)identity->st_dev, (uintmax_t)identity->st_ino, (uintmax_t)opened_ns)
        : snprintf(line, sizeof(line), "%s %ju %ju\n", status,
                   (uintmax_t)identity->st_dev, (uintmax_t)identity->st_ino);
    if (length <= 0 || (size_t)length >= sizeof(line))
        return false;
    if (output.fd >= 0)
        return write(output.fd, line, (size_t)length) == length;
    return !output.is_pipe && fputs(line, stdout) >= 0 && fflush(stdout) == 0;
}

static void report_raw_frame(int fd, const struct stat *identity, uint64_t ordinal, uint64_t revision) {
    char line[128];
    int length = snprintf(line, sizeof(line), "CAPTURE_RAW_FRAME %ju %ju %ju %ju\n",
                          (uintmax_t)identity->st_dev, (uintmax_t)identity->st_ino,
                          (uintmax_t)ordinal, (uintmax_t)revision);
    /* Shorter than PIPE_BUF, so a nonblocking write emits a complete line
       or leaves it out. Raw frame delivery never waits for optional metadata. */
    if (length > 0 && (size_t)length < sizeof(line))
        (void)write(fd, line, (size_t)length);
}

static bool two_repeats_at_fps(unsigned int fps) {
    return fps >= 30 && fps <= 60;
}

enum { CAPTURE_MAX_ROW_SPANS = 16 };

enum capture_row_result {
    CAPTURE_ROW_RECORD,
    CAPTURE_ROW_RECORD_TOO_WIDE,
    CAPTURE_ROW_RECORD_UNAVAILABLE,
};

struct capture_record {
    unsigned char header[2 + CAPTURE_MAX_ROW_SPANS * 4];
    struct iovec pieces[1 + CAPTURE_MAX_ROW_SPANS * 2];
    int count;
};

/* Test the end first so a run that changes all the way through takes one
   comparison. Grow across equal rows, then split only the differing block. */
static int trim_equal_capture_tail(const unsigned char *pixels, size_t width,
                                   size_t luma, int first, int end) {
    for (int step = 1; first < end; step *= 2) {
        int block = end - step;
        if (block < first) block = first;
        if (equal_capture_rows(pixels, g_write, width, luma, block, end - block)) {
            end = block;
            continue;
        }
        /* This block contains a difference, so its first row never has
           to be compared separately. */
        while (block + 1 < end) {
            const int mid = block + (end - block) / 2;
            if (equal_capture_rows(pixels, g_write, width, luma, mid, end - mid))
                end = mid;
            else
                block = mid;
        }
        return end;
    }
    return first;
}

/* The old write mask covers every change since selection, including grabs
   skipped during a slow write. The initial comparison already ruled out
   changes before first_changed_row. Prepare spans before rotating the mask. */
static enum capture_row_result capture_changed_rows(struct capture_record *record,
        unsigned char *pixels, const unsigned char *dirty, int first_changed_row) {
    const size_t width = (size_t)g_out_w;
    const size_t luma = width * g_out_h;
    int spans = 0, covered = 0;
    int first = next_mask_row(dirty, first_changed_row, g_chroma_rows, true);
    while (first < g_chroma_rows) {
        const int end = next_mask_row(dirty, first, g_chroma_rows, false);
        /* Even a contiguous dirty run can end with rows that reverted
           or quantized to the same NV12 pixels. Keep the known first change. */
        const int changed_end = trim_equal_capture_tail(pixels, width, luma,
                first + (first == first_changed_row), end);
        const int rows = changed_end - first;
        if (!rows) {
            first = next_mask_row(dirty, end, g_chroma_rows, true);
            continue;
        }
        covered += rows;
        if (spans == CAPTURE_MAX_ROW_SPANS) return CAPTURE_ROW_RECORD_UNAVAILABLE;
        if (covered * 2 >= g_chroma_rows) return CAPTURE_ROW_RECORD_TOO_WIDE;
        unsigned char *header = record->header + 2 + 4 * spans;
        header[0] = (unsigned char)(first >> 8);
        header[1] = (unsigned char)first;
        header[2] = (unsigned char)(rows >> 8);
        header[3] = (unsigned char)rows;
        const size_t offset = first * width;
        const size_t bytes = rows * width;
        record->pieces[1 + 2 * spans] = (struct iovec){ pixels + 2 * offset, 2 * bytes };
        record->pieces[2 + 2 * spans] = (struct iovec){ pixels + luma + offset, bytes };
        spans++;
        first = next_mask_row(dirty, end, g_chroma_rows, true);
    }
    if (!spans) return CAPTURE_ROW_RECORD_UNAVAILABLE;
    record->header[0] = 2;
    record->header[1] = (unsigned char)spans;
    record->pieces[0] = (struct iovec){ record->header, (size_t)(2 + 4 * spans) };
    record->count = 1 + 2 * spans;
    return CAPTURE_ROW_RECORD;
}

/* A wide dirty run can include an unchanged middle. Check small groups only
   before falling back to a full picture, and stop as soon as the delta is too
   large. Most motion finds a difference at the start of each group. */
static bool omit_equal_capture_groups(unsigned char *refined, const unsigned char *pixels,
                                      int first_changed_row) {
    const size_t width = (size_t)g_out_w;
    const size_t luma = width * g_out_h;
    const int group_rows = 4;
    int covered = 0;
    memset(refined, 0, (size_t)g_dirty_bytes);
    for (int first = first_changed_row; first < g_chroma_rows;) {
        const int end = next_mask_row(g_dirty_write, first, g_chroma_rows, false);
        for (int row = first; row < end; row += group_rows) {
            const int count = end - row < group_rows ? end - row : group_rows;
            /* A chroma-only change in the first pair can stop the group
               before a comparison reads the rest of the luma rows. */
            if (row != first_changed_row
                    && equal_capture_rows(pixels, g_write, width, luma, row, 1)
                    && (count == 1 || equal_capture_rows(pixels, g_write, width, luma, row + 1, count - 1)))
                continue;
            covered += count;
            if (covered * 2 >= g_chroma_rows) return false;
            for (int cy = row; cy < row + count; cy++)
                refined[cy >> 3] |= (unsigned char)(1u << (cy & 7));
        }
        first = next_mask_row(g_dirty_write, end, g_chroma_rows, true);
    }
    return true;
}

static void prepare_capture_record(struct capture_record *record, enum capture_fifo_format format,
        bool fresh, bool seeded, unsigned char *pixels, int first_changed_row) {
    if (format == CAPTURE_ROWS && fresh && seeded && g_chroma_rows <= UINT16_MAX) {
        enum capture_row_result result = capture_changed_rows(record, pixels, g_dirty_write, first_changed_row);
        if (result == CAPTURE_ROW_RECORD) return;
        if (result == CAPTURE_ROW_RECORD_TOO_WIDE) {
            unsigned char refined[g_dirty_bytes];
            if (omit_equal_capture_groups(refined, pixels, first_changed_row)
                    && capture_changed_rows(record, pixels, refined, first_changed_row) == CAPTURE_ROW_RECORD)
                return;
        }
    }
    const bool repeat = format != CAPTURE_RAW && seeded && !fresh;
    record->count = 0;
    if (format != CAPTURE_RAW) {
        record->header[0] = repeat ? 1 : 0;
        record->pieces[record->count++] = (struct iovec){ record->header, 1 };
    }
    if (!repeat)
        record->pieces[record->count++] = (struct iovec){ pixels, (size_t)g_packed_size };
}

/* Writer thread: choose the newest frame when its slot is due and the FIFO
   can accept its first bytes. An idle writer sleeps until it has work or
   owes the encoder a keepalive.

   FIFO writes remain nonblocking after open so the writer can abandon an
   unresponsive encoder without holding a framebuffer indefinitely. */
static void *writer_thread(void *arg) {
    (void)arg;
    const long long ns_per_second = 1000000000LL;
    long long period_ns = 0;
    const long long keepalive_ns = IDLE_KEEPALIVE_MS * 1000000LL;
    long long next_allowed_ns = 0;
    long long last_write_ns = 0;
    long long last_paced_write_ns = 0;
    long long early_repeat_from_ns = 0;
    unsigned int early_repeats_left = 0;
    unsigned int early_still_generation = 0;
    bool previous_regular_repeat = false;
    uint64_t previous_settled_epoch = 0;
    long long next_progress_ms = 0;
    long long retry_fifo_resize_ms = 0;
    uint64_t ordinal = 0;
    uint64_t revision = 0;
    uint64_t frame_revision = 0;
    uint64_t tagged_revision = 0;
    int have_frame = 0;
    unsigned int frame_generation = 0;
    struct stat stalled_fifo;
    struct stat fifo_identity;
    bool have_fifo_identity = g_capture_fifo_fd >= 0 && fstat(g_capture_fifo_fd, &fifo_identity) == 0;
    int fifo_pin = -1;
    uint64_t opened_ns = 0;
    int awaiting_replacement = 0;
    bool stall_report_pending = false;
    struct writer_stdout output = open_writer_stdout();
    const int size_bound = getenv("USCREEN_SIZE_BOUND_FIFO") != NULL;
    const char *status_opt_in = getenv("USCREEN_CAPTURE_FIFO_STATUS_V2");
    const bool status_v2 = size_bound && status_opt_in && strcmp(status_opt_in, "1") == 0;
    const bool repeat_requested = capture_fifo_repeat_requested();
    enum capture_fifo_format format = CAPTURE_RAW;
    bool have_seed = false;
    int fifo_w = 0, fifo_h = 0;
    int reader_watch = -1;

    while (g_running) {
        int opened_fifo = 0;
        int first_changed_row = 0;
        bool early_repeat = false;
        unsigned int configured_repeats = 0;
        uint64_t settled_repeat_epoch = 0;
        long long awaiting_room_until_ns = 0;
        const int resuming_after_keepalive = last_write_ns != last_paced_write_ns;
        pthread_mutex_lock(&g_swap_mutex);
        while (g_running) {
            const unsigned int requested_fps = stream_fps();
            const long long requested_period = ns_per_second / requested_fps;
            if (requested_period != period_ns) {
                period_ns = requested_period;
                next_allowed_ns = last_paced_write_ns ? last_paced_write_ns + period_ns : 0;
            }
            if (frame_generation != g_mode_generation) {
                frame_generation = g_mode_generation;
                have_frame = 0;
                have_seed = false;
                early_repeat_from_ns = 0;
                early_repeats_left = 0;
                previous_regular_repeat = false;
                previous_settled_epoch = 0;
                awaiting_room_until_ns = 0;
            }
            if (early_still_generation != g_early_still_generation) {
                early_still_generation = g_early_still_generation;
                early_repeat_from_ns = 0;
                early_repeats_left = 0;
                previous_settled_epoch = 0;
            }
            if (!g_buffers_ready) {
                wait_for_writer_event(-1, 0);
                continue;
            }
            const int width = size_bound ? g_out_w : 0;
            const int height = size_bound ? g_out_h : 0;
            if (g_capture_fifo_fd < 0 || width != fifo_w || height != fifo_h) {
                pthread_mutex_unlock(&g_swap_mutex);
                if (awaiting_replacement && stall_report_pending)
                    stall_report_pending = !report_fifo_status(output, "CAPTURE_FIFO_STALLED", &stalled_fifo, opened_ns);
                enum capture_fifo_format opened_format = CAPTURE_RAW;
                bool waiting_for_link = false;
                struct stat next_identity;
                const struct stat *stalled = awaiting_replacement ? &stalled_fifo : NULL;
                int fd = try_open_fifo(width, height, repeat_requested,
                        stalled, &next_identity, &opened_format, &waiting_for_link);
                if (fd < 0 && reader_watch < 0) {
                    /* The sized names are hard links to the base FIFO.
                       Watch its inode, then retry to cover a racing open. */
                    reader_watch = inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
                    if (reader_watch >= 0) {
                        if (inotify_add_watch(reader_watch, g_fifo_path,
                                IN_OPEN | IN_ATTRIB | IN_MOVE_SELF | IN_DELETE_SELF | IN_DONT_FOLLOW) >= 0) {
                            fd = try_open_fifo(width, height, repeat_requested, stalled,
                                    &next_identity, &opened_format, &waiting_for_link);
                        } else {
                            close(reader_watch);
                            reader_watch = -1;
                        }
                    }
                }
                int next_pin = -1;
                uint64_t next_opened_ns = 0;
                if (fd >= 0 && status_v2) {
                    next_pin = pin_capture_fifo(&next_identity);
                    next_opened_ns = capture_fifo_opened_ns();
                    if (next_pin < 0 || next_opened_ns == 0) {
                        if (next_pin >= 0) close(next_pin);
                        close(fd);
                        fd = -1;
                    }
                }
                if (fd < 0) {
                    wait_for_capture_reader(&reader_watch, waiting_for_link);
                } else {
                    if (reader_watch >= 0) {
                        close(reader_watch);
                        reader_watch = -1;
                    }
                    /* Keep a previous reader open until the replacement is
                       ready. A switch back may have coalesced at the host. */
                    if (g_capture_fifo_fd >= 0) close(g_capture_fifo_fd);
                    if (fifo_pin >= 0) close(fifo_pin);
                    g_capture_fifo_fd = fd;
                    fifo_pin = next_pin;
                    fifo_identity = next_identity;
                    opened_ns = next_opened_ns;
                    have_fifo_identity = true;
                    format = opened_format;
                    have_seed = false;
                    retry_fifo_resize_ms = grow_capture_fifo(fd, CAPTURE_FIFO_CAPACITY_LIMIT) ? 0 : now_ms() + SMALL_FIFO_RESIZE_RETRY_MS;
                    ordinal = 0;
                    tagged_revision = 0;
                    fifo_w = width;
                    fifo_h = height;
                    awaiting_replacement = 0;
                    stall_report_pending = false;
                    early_repeat_from_ns = 0;
                    early_repeats_left = 0;
                    previous_regular_repeat = false;
                    previous_settled_epoch = 0;
                    awaiting_room_until_ns = 0;
                    opened_fifo = 1;
                    next_progress_ms = 0;
                }
                pthread_mutex_lock(&g_swap_mutex);
                continue;
            }
            /* Open the sized FIFO as soon as the encoder is ready. Its first
               picture belongs to the first successful grab in this mode. */
            if (!have_frame && (!g_latest_valid || !g_latest_grab_us)) {
                wait_for_writer_event(-1, 0);
                continue;
            }
            configured_repeats = g_early_still_repeats;
            /* The compositor may choose a different mode from the one requested. */
            if (configured_repeats == 2 && (!two_repeats_at_fps(requested_fps) || g_out_w > 1280 || g_out_h > 720))
                configured_repeats = 0;
            long long deadline = next_allowed_ns;
            early_repeat = false;
            settled_repeat_epoch = 0;
            struct timespec now;
            clock_gettime(CLOCK_MONOTONIC, &now);
            long long now_ns = now.tv_sec * ns_per_second + now.tv_nsec;
            // The native encoder counts full and row records from its own FIFO seed.
            // External FFmpeg instead follows the revisions in the metadata pipe.
            const uint64_t output_revision = format == CAPTURE_RAW ? frame_revision : tagged_revision;
            bool settled = have_frame && output_revision && g_settled_picture.revision == output_revision
                && have_fifo_identity && g_settled_picture.expires_ns > now_ns
                && g_settled_picture.device == (uint64_t)fifo_identity.st_dev
                && g_settled_picture.inode == (uint64_t)fifo_identity.st_ino;
            /* Seed a replacement encoder immediately at the next slot.
               Cap keepalives at the configured rate even below 5 fps.
               A keepalive does not reserve a slot for pending damage. */
            if (!g_latest_valid && !opened_fifo) {
                const long long idle_interval_ns = period_ns > keepalive_ns ? period_ns : keepalive_ns;
                long long idle_deadline_ns = last_write_ns + idle_interval_ns;
                if (settled) {
                    long long quiet = last_write_ns + SETTLED_KEEPALIVE_MS * 1000000LL;
                    if (quiet > g_settled_picture.expires_ns) quiet = g_settled_picture.expires_ns;
                    if (idle_deadline_ns < quiet) {
                        idle_deadline_ns = quiet;
                        settled_repeat_epoch = g_settled_picture.epoch;
                    }
                }
                if (early_repeat_from_ns && configured_repeats) {
                    long long delay_ns = EARLY_STILL_REPEAT_MS * 1000000LL;
                    /* The explicit VAAPI policy was measured with two successors
                       33 ms apart. Start that interval after each completed write. */
                    if (configured_repeats == 2) {
                        delay_ns = VAAPI_STILL_REPEAT_MS * 1000000LL;
                        if (delay_ns < period_ns) delay_ns = period_ns;
                    }
                    const long long eligible_ns = early_repeat_from_ns + delay_ns;
                    const long long pace_ns = last_write_ns + period_ns;
                    const long long early_deadline_ns = eligible_ns > pace_ns ? eligible_ns : pace_ns;
                    if (early_deadline_ns < idle_deadline_ns) {
                        idle_deadline_ns = early_deadline_ns;
                        early_repeat = true;
                    }
                }
                if (deadline < idle_deadline_ns)
                    deadline = idle_deadline_ns;
            }
            if (now_ns >= deadline) {
                /* An identical NV12 frame does not need space in the FIFO. */
                first_changed_row = 0;
                if (have_frame && !opened_fifo && g_latest_valid) {
                    first_changed_row = first_changed_capture_row();
                    if (first_changed_row == g_chroma_rows) {
                        g_latest_valid = 0;
                        /* Do not clear dirty rows. A newer grab may have marked
                           rows for a frame that is still being converted. */
                        continue;
                    }
                }
                struct pollfd fifo = { .fd = g_capture_fifo_fd, .events = POLLOUT };
                if (poll(&fifo, 1, 0) != 1 || fifo.revents != POLLOUT) {
                    if (early_repeat) {
                        /* Skip an early repeat whose slot is already blocked. */
                        early_repeat_from_ns = 0;
                        early_repeats_left = 0;
                        continue;
                    }
                    if (!awaiting_room_until_ns)
                        awaiting_room_until_ns = now_ns + FIFO_WRITE_STALL_MS * 1000000LL;
                    bool reader_lost = fifo.revents & (POLLERR | POLLHUP | POLLNVAL);
                    if (reader_lost || now_ns >= awaiting_room_until_ns) {
                        if (!reader_lost && have_fifo_identity) {
                            stalled_fifo = fifo_identity;
                            awaiting_replacement = 1;
                            stall_report_pending = true;
                        }
                        fprintf(stderr, "[evdi-helper] Encoder not reading — closing FIFO\n");
                        close(g_capture_fifo_fd);
                        g_capture_fifo_fd = -1;
                        continue;
                    }
                    wait_for_writer_event(awaiting_room_until_ns - now_ns, POLLOUT);
                    continue;
                }
                /* An already paced quiet picture can leave the decoder
                   waiting for two successors to a real content change. */
                if (g_latest_valid && g_latest_grab_us > 0 && !opened_fifo && configured_repeats == 1
                        && settled && previous_settled_epoch && previous_settled_epoch == g_settled_picture.epoch)
                    configured_repeats = 2;
                last_write_ns = now_ns;
                break;
            }
            awaiting_room_until_ns = 0;
            wait_for_writer_event(deadline - now_ns, 0);
        }
        if (!g_running) {
            pthread_mutex_unlock(&g_swap_mutex);
            break;
        }
        const int fresh = g_latest_valid;
        const long long grab_us = g_latest_grab_us;
        struct capture_record record;
        prepare_capture_record(&record, format, fresh, have_seed && !opened_fifo,
                               fresh ? g_latest : g_write, first_changed_row);
        if (fresh) {
            unsigned char *tmp = g_write;
            g_write = g_latest;
            g_latest = tmp;
            unsigned char *dtmp = g_dirty_write;
            g_dirty_write = g_dirty_latest;
            g_dirty_latest = dtmp;
            g_latest_valid = 0;
            have_frame = 1;
            frame_revision = ++revision;
        }
        unsigned char *frame = g_write;
        g_write = NULL;
        g_preview_in_flight = frame;
        pthread_mutex_unlock(&g_swap_mutex);

        if (fresh || opened_fifo) {
            /* Keep the absolute schedule through small delays. Start it
               from this write when resuming after an idle keepalive. */
            if (!next_allowed_ns || resuming_after_keepalive || last_write_ns - next_allowed_ns > 4 * period_ns)
                next_allowed_ns = last_write_ns;
            next_allowed_ns += period_ns;
            last_paced_write_ns = last_write_ns;
        }

        /* Bound the time without write progress. POLLOUT guarantees room for
           some bytes, so keep the descriptor nonblocking for a whole frame. */
        long long write_deadline = now_ms() + FIFO_WRITE_STALL_MS;
        bool first_write = true;
        struct iovec *piece = record.pieces;
        int pending = record.count;
        while (pending > 0 && g_running) {
            long long wait_ms = first_write ? 0 : write_deadline - now_ms();
            /* The reader may free space while this thread is descheduled past its deadline. */
            bool expired_write_attempt = !first_write && wait_ms <= 0;
            if (wait_ms > 0) {
                struct pollfd wfd = { .fd = g_capture_fifo_fd, .events = POLLOUT };
                int pr = poll(&wfd, 1, (int)wait_ms);
                if (pr < 0 && errno == EINTR) continue;
                if (pr < 0 || (wfd.revents & (POLLERR | POLLHUP | POLLNVAL))) {
                    fprintf(stderr, "[evdi-helper] Encoder not reading — closing FIFO\n");
                    close(g_capture_fifo_fd);
                    g_capture_fifo_fd = -1;
                    break;
                }
                expired_write_attempt = pr == 0;
            }
            if (first_write) {
                first_write = false;
                if (output.fd >= 0 && have_fifo_identity && atomic_load(&g_capture_frame_metadata))
                    report_raw_frame(output.fd, &fifo_identity, ordinal, frame_revision);
            }
            ssize_t written = pending == 1 ? write(g_capture_fifo_fd, piece->iov_base, piece->iov_len)
                                          : writev(g_capture_fifo_fd, piece, pending);
            if (written <= 0) {
                const bool transient = written < 0 && (errno == EINTR || errno == EAGAIN);
                if (transient && !expired_write_attempt) continue;
                bool expired_without_progress = expired_write_attempt && (written == 0 || transient);
                if (expired_without_progress && have_fifo_identity) {
                    stalled_fifo = fifo_identity;
                    awaiting_replacement = 1;
                    stall_report_pending = true;
                }
                if (expired_without_progress)
                    fprintf(stderr, "[evdi-helper] Encoder not reading — closing FIFO\n");
                else
                    fprintf(stderr, "[evdi-helper] FIFO write failed: %s\n", strerror(errno));
                close(g_capture_fifo_fd);
                g_capture_fifo_fd = -1;
                break;
            }
            size_t bytes = (size_t)written;
            while (pending > 0 && bytes >= piece->iov_len) {
                bytes -= piece->iov_len;
                piece++;
                pending--;
            }
            if (bytes) {
                piece->iov_base = (unsigned char *)piece->iov_base + bytes;
                piece->iov_len -= bytes;
            }
            write_deadline = now_ms() + FIFO_WRITE_STALL_MS;
        }
        if (format != CAPTURE_RAW && !pending && g_capture_fifo_fd >= 0) {
            if (!have_seed || fresh)
                tagged_revision++;
            have_seed = true;
        }
        /* Keepalive replays don't contribute to capture latency. */
        long long latency_us = g_capture_stats && fresh && !pending && grab_us > 0 ? now_us() - grab_us : -1;
        pthread_mutex_lock(&g_swap_mutex);
        g_preview_in_flight = NULL;
        /* Give the buffer back only if the grabber still uses its
           generation. Its dirty mask was tracked until the mode changed. */
        if (frame_generation == g_mode_generation) {
            g_write = frame;
            frame = NULL;
        }
        if (latency_us >= 0 && latency_us < 1000000 && g_lat_count < LAT_SAMPLES)
            g_lat_us[g_lat_count++] = (int)latency_us;
        pthread_mutex_unlock(&g_swap_mutex);
        if (frame) free(frame);

        if (awaiting_replacement && stall_report_pending)
            stall_report_pending = !report_fifo_status(output, "CAPTURE_FIFO_STALLED", &stalled_fifo, opened_ns);
        if (!pending && g_capture_fifo_fd >= 0) {
            /* Arm after damage breaks the idle cadence. Later damage uses
               the remaining repeats for the newest picture without refilling them. */
            if (fresh) {
                if (!frame_revision)
                    early_repeats_left = 0;
                else if (previous_regular_repeat || early_repeats_left > configured_repeats)
                    early_repeats_left = configured_repeats;
            } else if (early_repeat) {
                early_repeats_left--;
            } else {
                early_repeats_left = 0;
            }
            early_repeat_from_ns = early_repeats_left ? now_us() * 1000LL : 0;
            previous_regular_repeat = !fresh && !opened_fifo && !early_repeat;
            previous_settled_epoch = previous_regular_repeat ? settled_repeat_epoch : 0;
            ordinal++;
            long long now = now_ms();
            if (now >= next_progress_ms && have_fifo_identity) {
                (void)report_fifo_status(output, "CAPTURE_FIFO_PROGRESS", &fifo_identity, opened_ns);
                next_progress_ms = now + 1000;
            }
            /* A transient per-user pipe limit can leave a stream with just
               two pages. Recheck after a complete frame without reopening it. */
            if (retry_fifo_resize_ms && now >= retry_fifo_resize_ms) {
                retry_fifo_resize_ms = grow_capture_fifo(g_capture_fifo_fd, CAPTURE_FIFO_CAPACITY_LIMIT) ? 0 : now + SMALL_FIFO_RESIZE_RETRY_MS;
            }
        }
    }
    if (reader_watch >= 0) close(reader_watch);
    if (fifo_pin >= 0) close(fifo_pin);
    if (output.fd >= 0) close(output.fd);
    return NULL;
}

static void apply_capture_controls(const unsigned char *controls, size_t count, int card) {
    /* Only the control-reader thread touches the partial message. All bytes
       in a grant are ignored by older helpers, including the start marker. */
    static unsigned int received = SETTLED_WORDS * SETTLED_OCTAL_DIGITS;
    static uint64_t words[SETTLED_WORDS];
    /* A settings update can apply rate and repeat policy together. The
       writer sees one snapshot and any intervening policy cancellation. */
    pthread_mutex_lock(&g_swap_mutex);
    const unsigned int previous_fps = atomic_load(&g_fps);
    unsigned int fps = previous_fps;
    unsigned int early_repeats = g_early_still_repeats;
    bool repeats_changed = false;
    bool settled_changed = false;
    bool report_state = false;
    for (size_t i = 0; i < count; i++) {
        const unsigned char command = controls[i];
        if (command == CAPTURE_SETTLED_START) {
            memset(words, 0, sizeof(words));
            received = 0;
            continue;
        }
        if (command >= CAPTURE_SETTLED_DIGIT) {
            if (received == SETTLED_WORDS * SETTLED_OCTAL_DIGITS) continue;
            unsigned int digit = command - CAPTURE_SETTLED_DIGIT;
            if (received % SETTLED_OCTAL_DIGITS == 0 && digit > 1) {
                received = SETTLED_WORDS * SETTLED_OCTAL_DIGITS;
                continue;
            }
            unsigned int word = received / SETTLED_OCTAL_DIGITS;
            words[word] = (words[word] << 3) | digit;
            if (++received == SETTLED_WORDS * SETTLED_OCTAL_DIGITS) {
                uint64_t now = (uint64_t)now_ms();
                if (words[3] <= now || words[3] - now > SETTLED_LEASE_MS
                        || words[3] > LLONG_MAX / 1000000ULL)
                    continue;
                /* A renewal keeps the evidence of a quiet write. A revoke,
                   expiration, new FIFO or new picture starts a new lease. */
                if (g_settled_picture.expires_ns / 1000000LL <= (long long)now
                        || g_settled_picture.device != words[0] || g_settled_picture.inode != words[1]
                        || g_settled_picture.revision != words[2])
                    g_settled_picture.epoch++;
                g_settled_picture.device = words[0];
                g_settled_picture.inode = words[1];
                g_settled_picture.revision = words[2];
                g_settled_picture.expires_ns = (long long)words[3] * 1000000LL;
                settled_changed = true;
            }
            continue;
        }
        /* Zero is an explicit revoke. The existing controls, including the
           adoption query, also discard any partial message and active grant. */
        received = SETTLED_WORDS * SETTLED_OCTAL_DIGITS;
        if (g_settled_picture.expires_ns) {
            g_settled_picture.expires_ns = 0;
            settled_changed = true;
        }
        if (command >= 1 && command <= 240)
            fps = command;
        else if (command == CAPTURE_METADATA_ENABLE || command == CAPTURE_METADATA_DISABLE)
            atomic_store(&g_capture_frame_metadata, command == CAPTURE_METADATA_ENABLE);
        else if (command == CAPTURE_STATE_QUERY)
            report_state = true;
        else if (command == CAPTURE_EARLY_REPEAT_ENABLE || command == CAPTURE_EARLY_REPEAT_DISABLE ||
                 command == CAPTURE_EARLY_REPEAT_TWO) {
            const unsigned int requested = command == CAPTURE_EARLY_REPEAT_TWO ? 2 : command == CAPTURE_EARLY_REPEAT_ENABLE;
            repeats_changed |= requested != early_repeats;
            early_repeats = requested;
        }
    }
    const bool fps_changed = fps != previous_fps;
    if (fps_changed) {
        atomic_store(&g_fps, fps);
        if (early_repeats == 2 && !two_repeats_at_fps(fps))
            repeats_changed = true;
    }
    if (repeats_changed) {
        g_early_still_repeats = early_repeats;
        g_early_still_generation++;
    }
    pthread_mutex_unlock(&g_swap_mutex);
    if (fps_changed || repeats_changed || settled_changed)
        notify_writer();
    if (fps_changed)
        fprintf(stderr, "[evdi-helper] Capture rate: %u fps card=%d\n", fps, card);
    if (report_state) {
        /* Answer from the event thread, where geometry and buffer registration
           change together. A controller reopening its event reader can learn
           both sizes without requesting a new DRM mode or touching scanout. */
        bool ready = g_have_mode && g_buffer_registered;
        if (g_fifo_path && capture_fifo_repeat_requested()) {
            printf("CAPTURE_FIFO_REPEAT_V1 card%d\n", card);
            printf("CAPTURE_FIFO_ROWS_V1 card%d\n", card);
        }
        if (g_preview_fifo_path)
            printf("PREVIEW_FIFO_REPEAT_V1 card%d\n", card);
        printf("CAPTURE_STATE %d %d %d %u %d %d %u\n", card,
               ready ? g_mode_w : 0, ready ? g_mode_h : 0, ready ? atomic_load(&g_display_refresh) : 0,
               ready ? g_out_w : 0, ready ? g_out_h : 0, fps);
        fflush(stdout);
    }
}

static void run_event_loop(evdi_handle handle, int card) {
    struct evdi_event_context evtctx = {
        .dpms_handler = on_dpms,
        .mode_changed_handler = on_mode_changed,
        .update_ready_handler = on_update_ready,
        .crtc_state_handler = on_crtc_state,
        .cursor_set_handler = on_cursor_set,
        .cursor_move_handler = on_cursor_move,
        .user_data = NULL,
    };

    struct pollfd fds[] = {
        { .fd = evdi_get_event_ready(handle), .events = POLLIN },
        { .fd = getenv("USCREEN_FRAME_RATE_CONTROL") ? STDIN_FILENO : -1, .events = POLLIN },
        { .fd = g_shutdown_event, .events = POLLIN },
    };

    long long last_stats_ms = now_ms();
    long long last_fallback_grab_ms = 0;
    if (getenv("USCREEN_NO_PIPELINE")) g_pipeline = 0;
    long long stats_grab_base = 0;

    while (g_running) {
        /* Sleep exactly until the next capture request is due instead of a
           fixed 4ms tick. The fixed tick quantised every request to a 4ms grid,
           adding up to 4ms of jitter per frame — a quarter of the entire budget
           at 60fps, and half of it at 120.
           With no mode there is nothing to request, and the deadline below
           would sit permanently in the past — poll would return instantly and
           the loop would spin at 100% of a core. Wait on events only. */
        int timeout_ms;
        if (!g_have_mode) {
            timeout_ms = -1;
        } else if (g_update_state == UPDATE_READY) {
            timeout_ms = 0;
        } else if (g_update_state == UPDATE_WAITING) {
            /* A still desktop can leave a request pending indefinitely.
               Only the driver's update_ready event advances it. Retain the
               timer in diagnostic mode so capture statistics keep reporting. */
            timeout_ms = g_capture_stats ? 1000 : -1;
        } else {
            /* DRM and frame-rate changes can wake poll before this deadline. */
            long long due = g_last_request_ms + capture_request_period_ms();
            timeout_ms = (int)(due - now_ms());
            if (timeout_ms < 0) timeout_ms = 0;
        }

        int ret = poll(fds, sizeof(fds) / sizeof(fds[0]), timeout_ms);
        if (ret < 0) {
            if (errno == EINTR) continue;
            fprintf(stderr, "[evdi-helper] poll() error: %s\n", strerror(errno));
            break;
        }

        if (fds[2].revents)
            break;

        if (ret > 0 && (fds[0].revents & POLLIN)) {
            /* update_ready / mode_changed handlers fire from here */
            evdi_handle_events(handle, &evtctx);
        }

        if (ret > 0 && fds[1].revents) {
            /* One byte per control command. */
            unsigned char controls[32];
            ssize_t n = read(fds[1].fd, controls, sizeof(controls));
            if (n == 0 || (n < 0 && errno != EINTR && errno != EAGAIN))
                fds[1].fd = -1;
            if (n > 0)
                apply_capture_controls(controls, (size_t)n, card);
        }

        if (!g_have_mode)
            continue;

        long long now = now_ms();

        bool grabbed = capture_frame_if_ready(now);

        /* No watchdog on a pending request. The driver keeps the request
           flagged until it sends update_ready, and says nothing while the
           screen does not change, so a long wait is a still desktop, not a
           lost request. Grabbing anyway pulled pixels without an update_ready
           and the re-request after it was ignored as "already requested":
           both show up as kernel warnings, several a second on an idle
           desktop (#41). The writer thread keeps the stream alive on its own
           while nothing is grabbed. */

        /* Fallback grab once a second in case no events flow at all */
        if ((now - last_fallback_grab_ms) >= 1000) {
            last_fallback_grab_ms = now;
            if (!grabbed && g_update_state == UPDATE_IDLE)
                grab_now();
        }

        if (g_capture_stats && now - last_stats_ms >= 5000) {
            double elapsed = (now - last_stats_ms) / 1000.0;
            long long grabs = g_grab_count - stats_grab_base;
            fprintf(stderr, "[evdi-helper] %.1f grabs/s (total %lld), mode:%d dpms:%d pending:%d card=%d\n",
                    elapsed > 0 ? grabs / elapsed : 0,
                    g_grab_count, g_have_mode, g_dpms_on, g_update_state == UPDATE_WAITING, card);
            fprintf(stderr, "[evdi-helper] cycle: request→ready avg %.1fms (%d waited, %d immediate), grab avg %.1fms (%d, %d empty) card=%d\n",
                    g_wait_n ? g_wait_sum_us / 1000.0 / g_wait_n : 0.0, g_wait_n, g_immediate_n,
                    g_grab_n ? g_grab_sum_us / 1000.0 / g_grab_n : 0.0, g_grab_n, g_empty_n, card);
            g_wait_sum_us = 0; g_wait_n = 0; g_grab_sum_us = 0; g_grab_n = 0;
            g_immediate_n = 0; g_empty_n = 0;

            /* Capture-side latency: grab → convert → into the encoder's FIFO. */
            pthread_mutex_lock(&g_swap_mutex);
            int n = g_lat_count;
            int snapshot[LAT_SAMPLES];
            if (n > 0) memcpy(snapshot, g_lat_us, (size_t)n * sizeof(int));
            g_lat_count = 0;
            pthread_mutex_unlock(&g_swap_mutex);
            if (n > 0) {
                qsort(snapshot, (size_t)n, sizeof(int), cmp_int);
                fprintf(stderr,
                        "[evdi-helper] capture→fifo p50 %.1fms p95 %.1fms (%d frames) card=%d\n",
                        capture_percentile(snapshot, n, 50) / 1000.0,
                        capture_percentile(snapshot, n, 95) / 1000.0, n, card);
            }

            stats_grab_base = g_grab_count;
            last_stats_ms = now;
        }
    }
}

static int find_evdi_device(void) {
    DIR *dir = opendir("/sys/devices/platform");
    if (!dir) return -1;

    struct dirent *entry;
    int found = -1;
    while ((entry = readdir(dir)) != NULL) {
        if (strncmp(entry->d_name, "evdi.", 5) != 0)
            continue;

        char drm_path[PATH_MAX];
        snprintf(drm_path, sizeof(drm_path), "/sys/devices/platform/%s/drm", entry->d_name);

        DIR *drm_dir = opendir(drm_path);
        if (!drm_dir) continue;

        struct dirent *drm_entry;
        while ((drm_entry = readdir(drm_dir)) != NULL) {
            if (strncmp(drm_entry->d_name, "card", 4) != 0)
                continue;
            /* Only cards under an evdi.N platform device get here, so card0
               is a legitimate EVDI card too (the compositor may only open
               that one). Take the lowest across all devices. */
            int card = atoi(drm_entry->d_name + 4);
            if (found < 0 || card < found) {
                found = card;
            }
        }
        closedir(drm_dir);
    }
    closedir(dir);
    return found;
}

static int wait_for_device(int timeout_ms) {
    int waited = 0;
    const int step = 100;
    while (waited < timeout_ms) {
        int idx = find_evdi_device();
        if (idx >= 0) return idx;
        usleep(step * 1000);
        waited += step;
    }
    return -1;
}

int main(int argc, char *argv[]) {
    const char *capture_stats = getenv("USCREEN_CAPTURE_STATS");
    g_capture_stats = capture_stats && strcmp(capture_stats, "1") == 0;
    const char *edid_path = NULL;
    const char *fifo_path = NULL;
    const char *preview_fifo_path = NULL;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--edid") == 0 && i + 1 < argc) {
            edid_path = argv[++i];
        } else if (strcmp(argv[i], "--capture-fifo") == 0 && i + 1 < argc) {
            fifo_path = argv[++i];
        } else if (strcmp(argv[i], "--preview-fifo") == 0 && i + 1 < argc) {
            preview_fifo_path = argv[++i];
        } else if (strcmp(argv[i], "--scale") == 0 && i + 1 < argc) {
            g_scale = atoi(argv[++i]);
            if (g_scale < 1) g_scale = 1;
            if (g_scale > 4) g_scale = 4;
        } else if (strcmp(argv[i], "--card") == 0 && i + 1 < argc) {
            /* Pin a specific EVDI card. With several virtual displays each
               helper must own its own; find_evdi_device() would hand every
               one of them the same card. */
            g_pin_card = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--fps") == 0 && i + 1 < argc) {
            int fps = atoi(argv[++i]);
            atomic_store(&g_fps, fps >= 1 && fps <= 240 ? (unsigned int)fps : 60);
        } else if (strcmp(argv[i], "--conversion-threads") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "Missing conversion thread limit\n");
                return 1;
            }
            char *end;
            long limit = strtol(argv[++i], &end, 10);
            if (*end || limit < 1 || limit > MAX_CONV_THREADS) {
                fprintf(stderr, "Invalid conversion thread limit: %s\n", argv[i]);
                return 1;
            }
            g_conv_thread_limit = (int)limit;
        }
    }

    if (!edid_path) {
        fprintf(stderr, "Usage: %s --edid <edid.bin> [--capture-fifo <path>] [--preview-fifo <path>] [--fps <n>] [--scale <1-4>] [--conversion-threads <1-%d>]\n", argv[0], MAX_CONV_THREADS);
        return 1;
    }

    if (fifo_path) {
        g_writer_event = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (g_writer_event < 0) {
            perror("[evdi-helper] Create writer event");
            return 1;
        }
        g_capture_rebind_event = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (g_capture_rebind_event < 0)
            perror("[evdi-helper] Create capture rebind event");
        if (preview_fifo_path) {
            g_preview_event = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
            if (g_preview_event < 0) {
                perror("[evdi-helper] Create preview event");
                preview_fifo_path = NULL;
            }
        }
    }

    if (!setup_shutdown_signals()) {
        perror("[evdi-helper] Set up shutdown signals");
        return 1;
    }
    signal(SIGPIPE, SIG_IGN);

    /* Reuse an existing EVDI device if one is free (e.g. from a previous
       run) — adding a new DRM card on every restart floods the compositor
       with display hotplug events. */
    evdi_handle handle = EVDI_INVALID_HANDLE;
    int dev_idx = g_pin_card >= 0 ? g_pin_card : find_evdi_device();
    if (dev_idx >= 0) {
        handle = evdi_open(dev_idx);
        if (handle != EVDI_INVALID_HANDLE) {
            fprintf(stderr, "[evdi-helper] Reusing EVDI device /dev/dri/card%d\n", dev_idx);
        }
    }

    if (handle == EVDI_INVALID_HANDLE && g_pin_card >= 0) {
        fprintf(stderr, "[evdi-helper] Failed to open pinned EVDI card%d\n", g_pin_card);
        return 1;
    }
    if (handle == EVDI_INVALID_HANDLE) {
        fprintf(stderr, "[evdi-helper] Creating EVDI device...\n");
        int written = evdi_add_device();
        if (written < 0) {
            fprintf(stderr, "[evdi-helper] Failed to add EVDI device (err=%d)\n", written);
            return 1;
        }

        fprintf(stderr, "[evdi-helper] Waiting for EVDI device...\n");
        dev_idx = wait_for_device(5000);
        if (dev_idx < 0) {
            fprintf(stderr, "[evdi-helper] EVDI device did not appear within timeout.\n"
                            "[evdi-helper] Either the evdi kernel module is not loaded, or no device exists\n"
                            "[evdi-helper] and /sys/devices/evdi/add is root-only. Check `lsmod | grep evdi`;\n"
                            "[evdi-helper] then, once: echo 'options evdi initial_device_count=2' | sudo tee /etc/modprobe.d/uscreen-evdi.conf\n"
                            "[evdi-helper]            sudo modprobe -r evdi; sudo modprobe evdi   (or reboot)\n"
                            "[evdi-helper] The packages and install.sh do this — unless evdi-dkms failed to build, see docs/installation.md.\n");
            return 1;
        }
        fprintf(stderr, "[evdi-helper] Found EVDI device at /dev/dri/card%d\n", dev_idx);

        handle = evdi_open(dev_idx);
        if (handle == EVDI_INVALID_HANDLE) {
            fprintf(stderr, "[evdi-helper] Failed to open EVDI device /dev/dri/card%d\n", dev_idx);
            return 1;
        }
    }
    g_device_index = dev_idx;
    g_handle = handle;

    FILE *f = fopen(edid_path, "rb");
    if (!f) {
        fprintf(stderr, "[evdi-helper] Failed to open EDID file: %s\n", edid_path);
        evdi_close(handle);
        return 1;
    }
    fseek(f, 0, SEEK_END);
    long edid_size = ftell(f);
    if (edid_size <= 0 || edid_size > 32768) {
        fprintf(stderr, "[evdi-helper] Invalid EDID size: %ld\n", edid_size);
        fclose(f);
        evdi_close(handle);
        return 1;
    }
    fseek(f, 0, SEEK_SET);
    unsigned char *edid = malloc((size_t)edid_size);
    if (!edid) {
        fprintf(stderr, "[evdi-helper] Failed to allocate EDID buffer\n");
        fclose(f);
        evdi_close(handle);
        return 1;
    }
    size_t read_bytes = fread(edid, 1, (size_t)edid_size, f);
    fclose(f);
    if ((long)read_bytes != edid_size) {
        fprintf(stderr, "[evdi-helper] EDID read error: got %zu of %ld bytes\n", read_bytes, edid_size);
        free(edid);
        evdi_close(handle);
        return 1;
    }

    fprintf(stderr, "[evdi-helper] Connecting with EDID (%ld bytes)...\n", edid_size);
    evdi_connect(handle, edid, (unsigned int)edid_size, 0);
    free(edid);

    if (fifo_path && capture_fifo_repeat_requested()) {
        printf("CAPTURE_FIFO_REPEAT_V1 card%d\n", dev_idx);
        printf("CAPTURE_FIFO_ROWS_V1 card%d\n", dev_idx);
    }
    if (fifo_path && preview_fifo_path)
        printf("PREVIEW_FIFO_REPEAT_V1 card%d\n", dev_idx);
    printf("EVDI_CONNECTED card%d\n", dev_idx);
    fflush(stdout);

    pthread_t writer = 0;
    pthread_t preview_writer = 0;
    if (fifo_path) {
        const char *frame_metadata = getenv("USCREEN_CAPTURE_FRAME_METADATA");
        atomic_store(&g_capture_frame_metadata, frame_metadata && strcmp(frame_metadata, "1") == 0);
        const char *early_repeat = getenv("USCREEN_CAPTURE_EARLY_STILL_REPEAT");
        if (early_repeat && strcmp(early_repeat, "2") == 0)
            g_early_still_repeats = 2;
        else
            g_early_still_repeats = early_repeat && strcmp(early_repeat, "1") == 0;
        g_fifo_path = fifo_path;
        conv_pool_init();   /* spawn NV12 conversion workers before first grab */
        fprintf(stderr, "[evdi-helper] Capture FIFO: %s (opened on demand)\n", fifo_path);
        if (pthread_create(&writer, NULL, writer_thread, NULL) != 0) {
            fprintf(stderr, "[evdi-helper] Failed to start writer thread\n");
            return 1;
        }
        if (preview_fifo_path) {
            g_preview_fifo_path = preview_fifo_path;
            if (pthread_create(&preview_writer, NULL, preview_writer_thread, NULL) != 0) {
                fprintf(stderr, "[evdi-helper] Failed to start preview writer thread\n");
                stop_writer();
                pthread_join(writer, NULL);
                return 1;
            }
        }
    }

    fprintf(stderr, "[evdi-helper] Connected. Capture at %u fps. Entering event loop.\n", atomic_load(&g_fps));
    run_event_loop(handle, dev_idx);

    stop_writer();
    if (writer) pthread_join(writer, NULL);
    notify_event(g_preview_event);
    if (preview_writer) pthread_join(preview_writer, NULL);
    if (g_writer_event >= 0) close(g_writer_event);
    if (g_capture_rebind_event >= 0) close(g_capture_rebind_event);
    if (g_preview_event >= 0) close(g_preview_event);
    if (g_capture_fifo_fd >= 0) close(g_capture_fifo_fd);
    free(g_framebuffer);
    free(g_reference_frame);
    free(g_fill);
    free(g_latest);
    free(g_write);
    free(g_dirty_fill);
    free(g_dirty_latest);
    free(g_dirty_write);
    free(g_preview_dirty_rows);

    fprintf(stderr, "[evdi-helper] Disconnecting...\n");
    evdi_disconnect(handle);
    evdi_close(handle);
    g_handle = EVDI_INVALID_HANDLE;

    fprintf(stderr, "[evdi-helper] Done.\n");
    return 0;
}
