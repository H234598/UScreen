/* No DRM/X11 connection: fake kernel-facing grabs and inject worker-start
   failures. Conversion, mode handling, triple buffers and FIFO writes are real. */
#define _GNU_SOURCE
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <sys/inotify.h>
#include <time.h>
#include <sys/uio.h>
#include <unistd.h>
static int create_test_thread(pthread_t *, const pthread_attr_t *, void *(*)(void *), void *);
static int observe_writer_poll(struct pollfd *, nfds_t, int);
static int observe_inotify_init(int);
static int observe_writer_ppoll(struct pollfd *, nfds_t, const struct timespec *, const sigset_t *);
static int preview_fixture_clock_gettime(clockid_t, struct timespec *);
static ssize_t capture_fixture_write(int, const void *, size_t);
static ssize_t preview_deadline_fixture_writev(int, const struct iovec *, int);
#define writev preview_deadline_fixture_writev
#define pthread_create create_test_thread
#define poll observe_writer_poll
#define inotify_init1 observe_inotify_init
#define ppoll observe_writer_ppoll
#define clock_gettime preview_fixture_clock_gettime
#define write capture_fixture_write
#define main evdi_helper_main
#include "evdi_helper.c"
#undef main
#undef write
#undef writev
#undef clock_gettime
#undef ppoll
#undef inotify_init1
#undef poll
#undef pthread_create
#include <assert.h>
#include <limits.h>
#include <sys/resource.h>

static int grabs;
static int empty_grab;
static int update_requests;
static int update_ready_immediately;
static int check_rearm_after_grab = -1;
static int remaining_worker_starts = -1;
static atomic_int observed_fifo = -1;
static atomic_bool observed_full_wait;
static atomic_llong preview_fixture_now_ms;
static _Thread_local bool use_preview_fixture_clock;
static atomic_llong capture_fixture_now_ms;
static atomic_int capture_fixture_write_count;
static atomic_int main_fifo_write_calls;
static atomic_int main_fifo_writev_calls;
static atomic_int main_fifo_partial_writev_calls;
static atomic_int main_fifo_poll_calls;
static atomic_int quantized_fifo_to_count = -1;
static atomic_int quantized_fifo_polls;
static atomic_uint main_fifo_reader_polls;
static atomic_uint main_fifo_watch_opens;
static atomic_int main_fifo_reader_timeout;
static atomic_uint main_fifo_link_wakes;
static atomic_uint main_fifo_rebind_wakes;
static _Thread_local bool main_fifo_counted_writer;
static _Thread_local bool main_fifo_first_record_done;
static _Thread_local size_t main_fifo_first_record_bytes;
static atomic_bool capture_fixture_rescue_done;
static atomic_bool capture_fixture_drain_on_expiry;
static int capture_fixture_reader = -1;
static unsigned char *capture_fixture_rescued;
static size_t capture_fixture_rescued_size;
static _Thread_local bool use_capture_fixture_clock;
static _Thread_local bool capture_fixture_after_first_write;
static atomic_llong preview_deadline_fixture_now_ms;
static atomic_int preview_deadline_fixture_writes;
static atomic_int preview_deadline_fixture_expired_attempts;
static atomic_llong preview_deadline_fixture_first_write;
static atomic_llong preview_deadline_fixture_captured;
static atomic_bool preview_deadline_fixture_drain;
static atomic_bool preview_deadline_fixture_rebase;
static atomic_bool preview_deadline_fixture_expired;
static atomic_bool preview_deadline_fixture_expiry_fired;
static int preview_deadline_fixture_reader = -1;
static unsigned char *preview_deadline_fixture_bytes;
static size_t preview_deadline_fixture_capacity;
static _Thread_local bool use_preview_deadline_fixture_clock;
static bool expire_inside_poll;
static _Thread_local bool inside_fixture_poll;
static atomic_uint preview_initial_polls;
static atomic_uint preview_reader_waits;
static int event_loop_drm = -1;
static int event_loop_control = -1;
static unsigned int event_loop_polls;

static int preview_fixture_clock_gettime(clockid_t clock, struct timespec *time) {
    if (use_preview_deadline_fixture_clock && clock == CLOCK_MONOTONIC) {
        long long ms = atomic_load(&preview_deadline_fixture_now_ms);
        bool rebasing = atomic_exchange(&preview_deadline_fixture_rebase, false);
        if ((!expire_inside_poll || inside_fixture_poll)
                && !rebasing && atomic_load(&preview_deadline_fixture_writes) > 0
                && !atomic_load(&preview_deadline_fixture_expiry_fired)) {
            ms += PREVIEW_WRITE_STALL_MS + 1;
            atomic_store(&preview_deadline_fixture_expiry_fired, true);
            atomic_store(&preview_deadline_fixture_expired, true);
            if (atomic_load(&preview_deadline_fixture_drain)) {
                long long captured = atomic_load(&preview_deadline_fixture_captured);
                while ((size_t)captured < preview_deadline_fixture_capacity) {
                    ssize_t n = read(preview_deadline_fixture_reader,
                            preview_deadline_fixture_bytes + (size_t)captured,
                            preview_deadline_fixture_capacity - (size_t)captured);
                    if (n <= 0) break;
                    captured += n;
                }
                atomic_store(&preview_deadline_fixture_captured, captured);
            }
        }
        atomic_store(&preview_deadline_fixture_now_ms, ms);
        time->tv_sec = ms / 1000;
        time->tv_nsec = (ms % 1000) * 1000000;
        return 0;
    }
    if (use_capture_fixture_clock && clock == CLOCK_MONOTONIC) {
        long long ms = atomic_load(&capture_fixture_now_ms);
        if (atomic_load(&capture_fixture_write_count) > 0) {
            if (!capture_fixture_after_first_write) {
                capture_fixture_after_first_write = true;
            } else if ((!expire_inside_poll || inside_fixture_poll)
                    && !atomic_load(&capture_fixture_rescue_done)) {
                size_t used = 0;
                if (atomic_load(&capture_fixture_drain_on_expiry)) {
                    while (used < (size_t)g_packed_size) {
                        ssize_t n = read(capture_fixture_reader, capture_fixture_rescued + used,
                                (size_t)g_packed_size - used);
                        if (n <= 0) break;
                        used += (size_t)n;
                    }
                }
                capture_fixture_rescued_size = used;
                atomic_store(&capture_fixture_rescue_done, true);
                ms += FIFO_WRITE_STALL_MS + 1;
            }
        }
        atomic_store(&capture_fixture_now_ms, ms);
        time->tv_sec = ms / 1000;
        time->tv_nsec = (ms % 1000) * 1000000;
        return 0;
    }
    if (!use_preview_fixture_clock || clock != CLOCK_MONOTONIC)
        return clock_gettime(clock, time);
    long long ms = atomic_load(&preview_fixture_now_ms);
    time->tv_sec = ms / 1000;
    time->tv_nsec = (ms % 1000) * 1000000;
    return 0;
}

static void *preview_writer_with_fixture_clock(void *arg) {
    use_preview_fixture_clock = true;
    return preview_writer_thread(arg);
}

static void *preview_writer_with_deadline_fixture_clock(void *arg) {
    use_preview_deadline_fixture_clock = true;
    return preview_writer_thread(arg);
}

static void *capture_writer_with_fixture_clock(void *arg) {
    use_capture_fixture_clock = true;
    return writer_thread(arg);
}

static ssize_t capture_fixture_write(int fd, const void *buffer, size_t count) {
    bool first_record = main_fifo_counted_writer && fd == g_capture_fifo_fd
            && !main_fifo_first_record_done;
    if (first_record)
        atomic_fetch_add(&main_fifo_write_calls, 1);
    ssize_t written = write(fd, buffer, count);
    if (first_record && written > 0) {
        main_fifo_first_record_bytes += (size_t)written;
        if (main_fifo_first_record_bytes >= (size_t)g_packed_size + 1)
            main_fifo_first_record_done = true;
    }
    if (written > 0 && use_capture_fixture_clock && fd == g_capture_fifo_fd)
        atomic_fetch_add(&capture_fixture_write_count, 1);
    if (fd == g_preview_fifo_fd && use_preview_deadline_fixture_clock) {
        if (atomic_exchange(&preview_deadline_fixture_expired, false))
            atomic_fetch_add(&preview_deadline_fixture_expired_attempts, 1);
        if (written > 0) {
            if (atomic_load(&preview_deadline_fixture_writes) == 0)
                atomic_store(&preview_deadline_fixture_first_write, written);
            atomic_fetch_add(&preview_deadline_fixture_writes, 1);
            atomic_store(&preview_deadline_fixture_rebase, true);
        }
    }
    return written;
}

static ssize_t preview_deadline_fixture_writev(int fd, const struct iovec *iov, int count) {
    bool first_record = main_fifo_counted_writer && fd == g_capture_fifo_fd
            && !main_fifo_first_record_done;
    size_t requested = 0;
    for (int i = 0; i < count; i++) requested += iov[i].iov_len;
    if (first_record)
        atomic_fetch_add(&main_fifo_writev_calls, 1);
    ssize_t written = writev(fd, iov, count);
    if (first_record) {
        if (written > 0 && (size_t)written < requested)
            atomic_fetch_add(&main_fifo_partial_writev_calls, 1);
        if (written > 0) {
            main_fifo_first_record_bytes += (size_t)written;
            if (main_fifo_first_record_bytes >= (size_t)g_packed_size + 1)
                main_fifo_first_record_done = true;
        }
    }
    if (fd == g_preview_fifo_fd && use_preview_deadline_fixture_clock) {
        if (atomic_exchange(&preview_deadline_fixture_expired, false))
            atomic_fetch_add(&preview_deadline_fixture_expired_attempts, 1);
        if (written > 0) {
            if (atomic_load(&preview_deadline_fixture_writes) == 0)
                atomic_store(&preview_deadline_fixture_first_write, written);
            atomic_fetch_add(&preview_deadline_fixture_writes, 1);
            atomic_store(&preview_deadline_fixture_rebase, true);
        }
    }
    return written;
}

static void observe_full_fifo_wait(const struct pollfd *fds, nfds_t count) {
    int observed = atomic_load(&observed_fifo);
    if (observed < 0) return;
    for (nfds_t i = 0; i < count; i++) {
        if (fds[i].fd != observed || !(fds[i].events & POLLOUT)) continue;
        struct pollfd probe = { .fd = observed, .events = POLLOUT };
        if (poll(&probe, 1, 0) == 0) atomic_store(&observed_full_wait, true);
    }
}

static void *signal_capture_shutdown(void *unused) {
    (void)unused;
    /* Deliver SIGTERM to this thread before the capture thread enters poll. */
    assert(raise(SIGTERM) == 0);
    return NULL;
}

static int observe_inotify_init(int flags) {
    int watch = inotify_init1(flags);
    if (main_fifo_counted_writer && watch >= 0)
        atomic_fetch_add(&main_fifo_watch_opens, 1);
    return watch;
}

static int observe_writer_poll(struct pollfd *fds, nfds_t count, int ms) {
    if (event_loop_drm >= 0 && fds[0].fd == event_loop_drm) {
        assert(ms == -1 && "idle capture must wait for an event");
        switch (event_loop_polls++) {
        case 0:
        case 2:
            assert(eventfd_write(event_loop_drm, 1) == 0);
            break;
        case 1: {
            unsigned char fps = 90;
            assert(write(event_loop_control, &fps, 1) == 1);
            break;
        }
        case 3: {
            assert(grabs == 1 && update_requests == 2);
            pthread_t signal_thread;
            assert(pthread_create(&signal_thread, NULL, signal_capture_shutdown, NULL) == 0);
            assert(pthread_join(signal_thread, NULL) == 0);
            break;
        }
        default:
            assert(false && "unexpected capture poll");
        }
    }
    if (count == 1 && ms == 0 && fds[0].fd >= 0
            && (fds[0].events & POLLOUT) && fds[0].fd == atomic_load(&quantized_fifo_to_count))
        atomic_fetch_add(&quantized_fifo_polls, 1);
    if (count == 2 && fds[0].fd == g_preview_event)
        atomic_fetch_add(&preview_reader_waits, 1);
    if (count == 1 && ms > 0 && (fds[0].events & POLLOUT)) {
        const bool capture = use_capture_fixture_clock && fds[0].fd == g_capture_fifo_fd;
        const bool preview = use_preview_deadline_fixture_clock && fds[0].fd == g_preview_fifo_fd;
        if (preview && atomic_load(&preview_deadline_fixture_writes) == 0)
            atomic_fetch_add(&preview_initial_polls, 1);
        if (expire_inside_poll
                && ((capture && atomic_load(&capture_fixture_write_count) > 0
                     && !atomic_load(&capture_fixture_rescue_done))
                    || (preview && atomic_load(&preview_deadline_fixture_writes) > 0
                        && !atomic_load(&preview_deadline_fixture_expiry_fired)))) {
            /* The reader can drain after the kernel decides on a timeout,
               but before the writer starts running again in user space. */
            struct timespec time;
            inside_fixture_poll = true;
            preview_fixture_clock_gettime(CLOCK_MONOTONIC, &time);
            inside_fixture_poll = false;
            fds[0].revents = 0;
            return 0;
        }
    }
    const bool waiting_for_reader = main_fifo_counted_writer && count == 2
        && fds[1].fd == g_capture_rebind_event
        && fds[0].fd >= 0 && fds[0].events == POLLIN;
    if (waiting_for_reader) {
        atomic_store(&main_fifo_reader_timeout, ms);
        atomic_fetch_add(&main_fifo_reader_polls, 1);
    }
    if (main_fifo_counted_writer && !main_fifo_first_record_done
            && main_fifo_first_record_bytes > 0) {
        for (nfds_t i = 0; i < count; i++) {
            if (fds[i].fd == g_capture_fifo_fd && (fds[i].events & POLLOUT)) {
                atomic_fetch_add(&main_fifo_poll_calls, 1);
                break;
            }
        }
    }
    if (ms > 0) observe_full_fifo_wait(fds, count);
    int result = poll(fds, count, ms);
    if (waiting_for_reader && result > 0) {
        if (ms != 50 && (fds[0].revents & POLLIN))
            atomic_fetch_add(&main_fifo_link_wakes, 1);
        if (fds[1].revents & POLLIN)
            atomic_fetch_add(&main_fifo_rebind_wakes, 1);
    }
    return result;
}

static int observe_writer_ppoll(struct pollfd *fds, nfds_t count,
                                const struct timespec *timeout, const sigset_t *mask) {
    observe_full_fifo_wait(fds, count);
    return ppoll(fds, count, timeout, mask);
}

static int create_test_thread(pthread_t *thread, const pthread_attr_t *attr,
                              void *(*entry)(void *), void *arg) {
    if (remaining_worker_starts == 0) return EAGAIN;
    if (remaining_worker_starts > 0) remaining_worker_starts--;
    return pthread_create(thread, attr, entry, arg);
}

void evdi_register_buffer(evdi_handle handle, struct evdi_buffer buffer) {
    (void)handle; (void)buffer;
}

void evdi_unregister_buffer(evdi_handle handle, int id) {
    (void)handle; (void)id;
}

void evdi_grab_pixels(evdi_handle handle, struct evdi_rect *rects, int *n) {
    (void)handle;
    grabs++;
    if (empty_grab) {
        *n = 0;
        return;
    }
    rects[0] = (struct evdi_rect){0, 0, g_mode_w, g_mode_h};
    *n = 1;  /* reproduce full damage even when the pixels are unchanged */
}

bool evdi_request_update(evdi_handle handle, int buffer_id) {
    (void)handle;
    assert(buffer_id == 0 && g_update_state == UPDATE_IDLE);
    if (check_rearm_after_grab >= 0) {
        assert(grabs == check_rearm_after_grab);
        assert(!g_latest_valid && "request must precede publication");
        check_rearm_after_grab = -1;
    }
    update_requests++;
    return update_ready_immediately;
}

evdi_selectable evdi_get_event_ready(evdi_handle handle) {
    (void)handle;
    return event_loop_drm;
}

void evdi_handle_events(evdi_handle handle, struct evdi_event_context *context) {
    (void)handle;
    eventfd_t wake;
    assert(eventfd_read(event_loop_drm, &wake) == 0);
    if (!g_have_mode) {
        context->mode_changed_handler((struct evdi_mode){
            .width = 16, .height = 8, .refresh_rate = 60,
            .bits_per_pixel = 32, .pixel_format = FOURCC('X', 'R', '2', '4'),
        }, context->user_data);
    } else {
        context->update_ready_handler(0, context->user_data);
    }
}

static void mode(int w, int h, unsigned fmt) {
    on_mode_changed((struct evdi_mode){
        .width = w, .height = h, .refresh_rate = 60,
        .bits_per_pixel = 32, .pixel_format = fmt,
    }, NULL);
}

/* Consume the published frame through the same pointer/mask ownership boundary
   as the writer, without depending on thread scheduling in these checks. */
static void consume(void) {
    assert(g_latest_valid);
    unsigned char *tmp = g_write; g_write = g_latest; g_latest = tmp;
    tmp = g_dirty_write; g_dirty_write = g_dirty_latest; g_dirty_latest = tmp;
    g_latest_valid = 0;
}

static void black_frame(void) {
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    consume();
}

static void static_damage(void) {
    mode(4, 6, FOURCC('X','R','2','4'));
    black_frame();
    int before = grabs;
    for (int i = 0; i < 120; i++) {
        grab_now();
        assert(!g_latest_valid && "identical full damage must stay idle");
    }
    assert(grabs == before + 120); /* every EVDI grab still gets serviced */
}

static void odd_mode_crops_to_even_nv12(void) {
    assert(g_scale == 1);
    mode(5, 5, FOURCC('X','R','2','4'));
    consume(); /* mode seed */
    assert(g_out_w == 4 && g_out_h == 4);
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    for (int y = 0; y < 4; y++) {
        unsigned char *row = g_framebuffer + (size_t)y * g_mode_stride;
        for (int x = 0; x < 4; x++) {
            unsigned char *pixel = row + (size_t)x * 4;
            if (y < 2)
                pixel[x < 2 ? g_off_r : g_off_g] = 255;
            else if (x >= 2)
                pixel[g_off_b] = 255;
        }
    }
    grab_now();
    consume();
    const unsigned char expected[] = {
        63, 63, 172, 172,
        63, 63, 172, 172,
        16, 16,  32,  32,
        16, 16,  32,  32,
        103, 240,  41,  26,
        128, 128, 240, 118,
    };
    assert((size_t)g_packed_size == sizeof(expected));
    assert(memcmp(g_write, expected, sizeof(expected)) == 0);

    for (int y = 0; y < g_out_h; y++)
        g_framebuffer[(size_t)y * g_mode_stride + (size_t)g_out_w * 4 + g_off_r] = 255;
    int before = grabs;
    grab_now();
    assert(grabs == before + 1 && !g_latest_valid);
}

static void small_conversions_do_not_wake_the_pool(void) {
    if (g_nthreads == 1) return;
    mode(1920, 1202, FOURCC('X','R','2','4'));
    unsigned char *output = malloc((size_t)g_packed_size);
    assert(output);
    memset(output, 0xff, (size_t)g_packed_size);
    unsigned char dirty[g_dirty_bytes];
    memset(dirty, 0, sizeof(dirty));
    int last = g_chroma_rows - 1;
    dirty[0] = 1;
    dirty[last / 8] = (unsigned char)(0xffu << (last % 8)); /* final pair and padding */
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    g_framebuffer[g_off_g] = 255;
    unsigned int generation = g_pool_gen;

    bgra_to_nv12(g_framebuffer, output, dirty, NULL);
    assert(g_pool_gen == generation);
    assert(output[0] == 172);
    assert(output[2 * g_out_w] == 0xff);
    assert(output[(g_out_h - 1) * g_out_w] == 16);

    /* A mask containing only padding must leave every plane untouched. */
    dirty[0] = 0;
    dirty[last / 8] &= (unsigned char)~(1u << (last % 8));
    memset(output, 0xff, (size_t)g_packed_size);
    bgra_to_nv12(g_framebuffer, output, dirty, NULL);
    assert(g_pool_gen == generation);
    for (int i = 0; i < g_packed_size; i++) assert(output[i] == 0xff);

    /* A large change near the top must use the pool even when the dirty
       rows would all belong to one equal-height strip. */
    enum { clustered_rows = 81 };
    memset(dirty, 0, sizeof(dirty));
    memset(dirty, 0xff, clustered_rows / 8);
    dirty[clustered_rows / 8] = 1u;
    dirty[sizeof(dirty) - 1] = 0xfe; /* padding in the 601st row's mask byte */
    memset(output, 0xff, (size_t)g_packed_size);
    bgra_to_nv12(g_framebuffer, output, dirty, NULL);
    assert(g_pool_gen == generation + 1);
    for (int i = 0; i < g_nthreads; i++) {
        int rows = 0;
        for (int cy = g_jobs[i].cy0; cy < g_jobs[i].cy1; cy++)
            rows += row_is_dirty(dirty, cy);
        assert(rows >= clustered_rows / g_nthreads);
        assert(rows <= (clustered_rows + g_nthreads - 1) / g_nthreads);
    }
    assert(output[0] == 172);
    assert(output[(2 * clustered_rows - 1) * g_out_w] == 16);
    assert(output[2 * clustered_rows * g_out_w] == 0xff);

    memset(dirty, 0xff, sizeof(dirty));
    bgra_to_nv12(g_framebuffer, output, dirty, NULL);
    assert(g_pool_gen == generation + 2);
    assert(output[0] == 172 && output[2 * g_out_w] == 16);
    free(output);
}

static void small_scaled_conversions_do_not_wake_the_pool(void) {
    if (g_nthreads == 1) return;
    g_scale = 2;
    mode(2560, 1600, FOURCC('X','R','2','4'));
    unsigned char *output = malloc((size_t)g_packed_size);
    assert(output);
    memset(output, 0xff, (size_t)g_packed_size);
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    for (int y = 0; y < 2; y++) {
        for (int x = 0; x < 2; x++)
            g_framebuffer[(size_t)y * g_mode_stride + x * 4 + g_off_g] = 255;
    }
    unsigned char dirty[g_dirty_bytes];
    memset(dirty, 0, sizeof(dirty));
    dirty[0] = 1;
    dirty[sizeof(dirty) - 1] = 0x80;
    unsigned int generation = g_pool_gen;
    bgra_to_nv12(g_framebuffer, output, dirty, NULL);
    assert(g_pool_gen == generation);
    assert(output[0] == 172);
    assert(output[2 * g_out_w] == 0xff);
    assert(output[(g_out_h - 1) * g_out_w] == 16);

    /* A scaled update just over the local budget needs one extra strip. */
    memset(g_jobs, 0, sizeof(g_jobs));
    dirty[0] = 0x7f;  /* seven contiguous pairs, plus the single pair at the end */
    bgra_to_nv12(g_framebuffer, output, dirty, NULL);
    assert(g_pool_gen == generation + 1);
    assert(g_jobs[2].cy1 == 0 && "medium scaled damage must only dispatch two strips");
    assert(g_jobs[0].cy1 == 4 && g_jobs[1].cy0 == 4 && g_jobs[1].cy1 == g_chroma_rows);
    assert(output[(2 * 7 - 1) * g_out_w] == 16);
    assert(output[2 * 7 * g_out_w] == 0xff);

    bgra_to_nv12(g_framebuffer, output, NULL, NULL);
    assert(g_pool_gen == generation + 2);
    assert(output[0] == 172 && output[2 * g_out_w] == 16);
    free(output);
    g_scale = 1;
}

static void scale_two_means_keep_channel_order_and_rounding(void) {
    enum { stride = 64, output_width = 7 };
    uint32_t source[3 * stride / sizeof(uint32_t)];
    unsigned char *pixels = (unsigned char *)source;
    for (size_t i = 0; i < sizeof(source); i++)
        pixels[i] = (unsigned char)(i * i + 37 * i + 11);

    /* Cover all byte orders accepted by the capture helper. Start at the
       second source row and stop before the padded end of each row. */
    const int layouts[][3] = {{0, 1, 2}, {2, 1, 0}, {1, 2, 3}, {3, 2, 1}};
    for (size_t i = 0; i < sizeof(layouts) / sizeof(*layouts); i++) {
        const int *channel = layouts[i];
        unsigned char output[output_width * 4 + 1];
        memset(output, 0xff, sizeof(output));
        scaled_row_means(pixels, stride, output_width, 2, 1, channel[0], channel[1], channel[2], output);
        for (int x = 0; x < output_width; x++) {
            for (int c = 0; c < 3; c++) {
                int offset = stride + 8 * x + channel[c];
                int sum = pixels[offset] + pixels[offset + 4]
                    + pixels[offset + stride] + pixels[offset + stride + 4];
                assert(output[4 * x + c] == sum / 4);
            }
            assert(output[4 * x + 3] == 0);
        }
        assert(output[output_width * 4] == 0xff);
    }
    puts("PASS: scale-two means preserve every supported byte order and padded row bounds");
}

static void nv12_chroma_matches_every_rgb_mean(void) {
    enum { colors = 256, width = 2 * colors };
    unsigned char rgb[width * 4], y0[width], y1[width], uv[width];
    for (int g = 0; g < colors; g++) {
        for (int b = 0; b < colors; b++) {
            for (int r = 0; r < colors; r++) {
                unsigned char *pixel = rgb + 8 * r;
                pixel[0] = b;
                pixel[1] = g;
                pixel[2] = r;
                pixel[3] = 0xff;
                memcpy(pixel + 4, pixel, 4);
            }
            /* A uniform 2x2 block yields the same mean as its four pixels. */
            convert_rows(rgb, rgb, y0, y1, uv, width, 2, 1, 0, NULL, NULL);
            for (int r = 0; r < colors; r++) {
                int y = ((47*r + 157*g + 16*b + 128) >> 8) + 16;
                int cb = (32896 - 25*r - 87*g + 112*b) / 256;
                int cr = (32896 + 112*r - 102*g - 10*b) / 256;
                assert(y0[2 * r] == y && y0[2 * r + 1] == y);
                assert(y1[2 * r] == y && y1[2 * r + 1] == y);
                assert(uv[2 * r] == cb);
                assert(uv[2 * r + 1] == cr);
            }
        }
    }
    puts("PASS: NV12 luma and chroma match the reference for all 16,777,216 RGB colors");
}

static void display_updates_do_not_wait_for_stream_rate(void) {
    mode(6, 6, FOURCC('X','R','2','4'));
    black_frame();
    unsigned int previous_fps = atomic_exchange(&g_fps, 30);
    assert(capture_request_period_ms() == 1000 / 60);
    assert(stream_fps() == 30);
    atomic_store(&g_display_refresh, 24);
    assert(stream_fps() == 24);
    assert(capture_request_period_ms() == 1000 / 24);
    atomic_store(&g_display_refresh, 60);

    int start_grabs = grabs;
    int start_requests = update_requests;
    g_framebuffer[g_off_r] = 255;
    g_update_state = UPDATE_WAITING;
    check_rearm_after_grab = start_grabs + 1;
    on_update_ready(0, NULL);
    assert(grabs == start_grabs + 1 && update_requests == start_requests + 1);
    assert(check_rearm_after_grab == -1 && g_update_state == UPDATE_WAITING);
    consume();
    assert(g_write[0] == 63); /* first red pixel was converted after rearming */

    mode(6, 6, FOURCC('X','R','2','4'));
    assert(g_update_state == UPDATE_WAITING && !capture_frame_if_ready(now_ms() + 100));
    mode(4, 8, FOURCC('X','R','2','4'));
    assert(g_update_state == UPDATE_WAITING && !capture_frame_if_ready(now_ms() + 100));
    assert(update_requests == start_requests + 1);

    consume(); /* mode seed */
    memset(g_framebuffer, 0, g_fb_size);
    g_framebuffer[g_off_g] = 255;
    start_grabs = grabs;
    check_rearm_after_grab = start_grabs + 1;
    update_ready_immediately = 1;
    on_update_ready(0, NULL);
    assert(grabs == start_grabs + 1 && check_rearm_after_grab == -1);
    assert(g_update_state == UPDATE_READY && update_requests == start_requests + 2);
    consume();
    assert(g_write[0] == 172); /* green published before any second grab */

    on_update_ready(0, NULL); /* an event cannot replace a cached immediate response */
    assert(grabs == start_grabs + 1 && g_update_state == UPDATE_READY);
    g_framebuffer[g_off_b] = 255;
    update_ready_immediately = 0;
    check_rearm_after_grab = start_grabs + 2;
    assert(capture_frame_if_ready(g_last_request_ms));
    assert(grabs == start_grabs + 2 && check_rearm_after_grab == -1);
    assert(g_update_state == UPDATE_WAITING && update_requests == start_requests + 3);
    consume();
    assert(g_write[0] == 188);
    assert(!capture_frame_if_ready(g_last_request_ms + 100));
    assert(update_requests == start_requests + 3);
    assert(atomic_load(&g_fps) == 30);

    g_pipeline = 0;
    assert(capture_request_period_ms() == 1000 / 30);
    on_update_ready(0, NULL);
    assert(g_update_state == UPDATE_IDLE && update_requests == start_requests + 3);
    update_ready_immediately = 1;
    long long due = g_last_request_ms + capture_request_period_ms();
    assert(!capture_frame_if_ready(due - 1));
    assert(capture_frame_if_ready(due));
    assert(g_update_state == UPDATE_IDLE && update_requests == start_requests + 4);
    g_pipeline = 1;
    update_ready_immediately = 0;
    atomic_store(&g_fps, previous_fps);
}

static void synchronous_rearm_requires_damage_and_yields(void) {
    mode(6, 6, FOURCC('X','R','2','4'));
    black_frame();
    int start_grabs = grabs;
    int start_requests = update_requests;
    g_update_state = UPDATE_IDLE;
    update_ready_immediately = 1;
    empty_grab = 1;

    long long due = g_last_request_ms + capture_request_period_ms();
    assert(capture_frame_if_ready(due));
    assert(grabs == start_grabs + 1 && update_requests == start_requests + 1);
    assert(g_update_state == UPDATE_IDLE && !g_latest_valid);
    assert(!capture_frame_if_ready(due + capture_request_period_ms() - 1));

    g_update_state = UPDATE_WAITING;
    on_update_ready(0, NULL);
    assert(grabs == start_grabs + 2 && update_requests == start_requests + 1);
    assert(g_update_state == UPDATE_IDLE && !g_latest_valid);
    empty_grab = 0;

    assert(capture_frame_if_ready(due + capture_request_period_ms()));
    assert(grabs == start_grabs + 3 && update_requests == start_requests + 3);
    /* A second immediate reply is handled by the next loop. The compositor's
       damage still gets acknowledged even if no RGB pixels have changed. */
    assert(g_update_state == UPDATE_READY && !g_latest_valid);
    update_ready_immediately = 0;
    assert(capture_frame_if_ready(g_last_request_ms));
    assert(grabs == start_grabs + 4 && update_requests == start_requests + 4);
    assert(g_update_state == UPDATE_WAITING && !g_latest_valid);
    assert(!capture_frame_if_ready(g_last_request_ms + 1000));

    g_update_state = UPDATE_IDLE;
    grab_now(); /* The watchdog's fallback grab has no outstanding request. */
    assert(grabs == start_grabs + 5 && update_requests == start_requests + 4);
    assert(g_update_state == UPDATE_IDLE && !g_latest_valid);
}

static void padding_and_unused_channel(void) {
    const unsigned formats[] = {
        FOURCC('X','R','2','4'), FOURCC('X','B','2','4'),
        FOURCC('R','X','2','4'), FOURCC('B','X','2','4'),
    };
    for (size_t f = 0; f < sizeof(formats) / sizeof(formats[0]); f++) {
        mode(4, 4, formats[f]);
        black_frame();
        int unused = 6 - g_off_r - g_off_g - g_off_b;
        for (int y = 0; y < g_mode_h; y++) {
            unsigned char *row = g_framebuffer + y * g_mode_stride;
            memset(row + 16, 0xff, (size_t)g_mode_stride - 16);
            for (int x = 0; x < g_mode_w; x++) row[x * 4 + unused] = 0xff;
        }
        grab_now();
        assert(!g_latest_valid && "padding/unused bytes are not visible changes");
        g_framebuffer[g_off_r] = 255;
        grab_now();
        assert(g_latest_valid && "a real pixel must wake capture immediately");
        consume();
        assert(g_write[0] == 63); /* limited-range BT.709 red, independently fixed */
        assert(g_write[1] == 16); /* its black neighbour must remain black */
        g_framebuffer[g_off_g] = 255;
        grab_now(); consume();
        assert(g_write[0] == 219); /* yellow */
        g_framebuffer[g_off_b] = 255;
        grab_now(); consume();
        assert(g_write[0] == 235); /* white */
    }
}

static void comparison_boundaries(void) {
    const int widths[] = {2, 14, 18, 34, 66};
    const unsigned formats[] = {FOURCC('X','R','2','4'), FOURCC('X','B','2','4'),
                                FOURCC('R','X','2','4'), FOURCC('B','X','2','4')};
    for (size_t f = 0; f < sizeof(formats) / sizeof(formats[0]); f++) {
        for (size_t n = 0; n < sizeof(widths) / sizeof(widths[0]); n++) {
            mode(widths[n], 4, formats[f]);
            black_frame();
            int channels[] = {g_off_r, g_off_g, g_off_b};
            int unused = 6 - g_off_r - g_off_g - g_off_b;
            for (int y = 1; y < 4; y += 2) {
                for (int x = 0; x < widths[n]; x++) {
                    for (int c = 0; c < 3; c++) {
                        unsigned char *pixel = g_framebuffer + y * g_mode_stride + x * 4;
                        pixel[channels[c]] = 1;
                        grab_now(); consume(); /* even one RGB bit must be noticed */
                        pixel[unused] ^= 0xff;
                        grab_now();
                        assert(!g_latest_valid);
                        pixel[channels[c]] = 0;
                        grab_now(); consume();
                    }
                }
            }
            if (widths[n] >= 4) {
                unsigned char *row = g_framebuffer + 3 * g_mode_stride;
                row[4 + g_off_r] = row[8 + g_off_r] = 1;
                grab_now(); consume(); /* equal differences must not cancel */
                row[4 + g_off_r] = row[8 + g_off_r] = 0;
                grab_now(); consume();
            }
        }
    }
}

static void older_conversion_rows_leave_the_current_rgb_reference_alone(void) {
    for (int scale = 1; scale <= 2; scale++) {
        g_scale = scale;
        mode(64 * scale, 40 * scale, FOURCC('X','R','2','4'));
        black_frame();
        const size_t older = (size_t)2 * scale * g_mode_stride;
        const size_t newer = (size_t)4 * scale * g_mode_stride;
        g_framebuffer[older + g_off_r] = 255;
        grab_now();
        consume();
        assert(g_reference_frame[older + g_off_r] == 255);
        assert(g_reference_frame[older + 3] == 0);
        assert(row_is_dirty(g_dirty_fill, 1));

        g_framebuffer[older + 3] = 0xff; /* ignored X byte in an older dirty row */
        g_framebuffer[newer + g_off_g] = 255;
        grab_now();
        assert(g_latest_valid);
        assert(g_reference_frame[older + 3] == 0);
        assert(g_reference_frame[newer + g_off_g] == 255);
        consume();
        grab_now();
        assert(!g_latest_valid);
    }
    g_scale = 1;
}

static void rgb_row_hint_keeps_ignored_bytes_and_other_columns_separate(void) {
    mode(82, 12, FOURCC('X','R','2','4'));
    black_frame();
    const size_t stride = (size_t)g_mode_stride;
    g_framebuffer[32 * 4 + g_off_r] = 255;
    g_framebuffer[2 * stride + 56 * 4 + g_off_g] = 255;
    g_framebuffer[4 * stride + 32 * 4 + g_off_b] = 255;
    g_framebuffer[6 * stride + 56 * 4 + 3] = 255; /* X byte in a recently changed block */
    g_framebuffer[8 * stride + 3 * 4 + g_off_b] = 255;
    g_framebuffer[10 * stride + 56 * 4 + g_off_r] = 255;

    unsigned char rows[g_dirty_bytes];
    assert(g_dirty_bytes == 1 && framebuffer_changed(rows));
    assert(rows[0] == 0x37);
    grab_now();
    consume();
    assert(g_write[32] == 63 && g_write[2 * g_out_w + 56] == 172);
    assert(g_write[4 * g_out_w + 32] == 32 && g_write[6 * g_out_w + 56] == 16);
    assert(g_write[8 * g_out_w + 3] == 32 && g_write[10 * g_out_w + 56] == 63);
}

static void buffer_rotation_and_mode(void) {
    mode(4, 4, FOURCC('X','R','2','4'));
    black_frame();
    for (int frame = 0; frame < 12; frame++) {
        int pixel = frame % 16;
        g_framebuffer[(pixel / 4) * g_mode_stride + (pixel % 4) * 4 + g_off_r] = 255;
        grab_now();
        consume();
        for (int i = 0; i < 16; i++)
            assert(g_write[i] == (i <= frame ? 63 : 16));
        grab_now();
        assert(!g_latest_valid);
    }
    mode(4, 4, FOURCC('X','R','2','4'));
    grab_now();
    assert(!g_latest_valid && "the same mode must preserve the valid RGB reference");

    on_mode_changed((struct evdi_mode){
        .width = 4, .height = 4, .refresh_rate = 30,
        .bits_per_pixel = 32, .pixel_format = FOURCC('X','R','2','4'),
    }, NULL);
    grab_now();
    assert(!g_latest_valid && "refresh changes do not invalidate converted pixels");

    mode(4, 4, FOURCC('X','B','2','4')); /* same bytes, different RGB meaning */
    grab_now();
    consume();
    assert(g_write[0] == 32); /* formerly red bytes now describe blue */
    mode(8, 6, FOURCC('X','R','2','4'));
    consume();
    black_frame();
    grab_now();
    assert(!g_latest_valid);
}

static void scaled_pixels(void) {
    g_scale = 2;
    mode(8, 8, FOURCC('X','R','2','4'));
    consume();
    black_frame();
    g_framebuffer[7 * g_mode_stride + 7 * 4 + g_off_r] = 255;
    grab_now();
    consume();
    assert(g_write[15] == 28); /* one red source pixel in a 2x2 black block */
    grab_now();
    assert(!g_latest_valid);
    g_scale = 1;
}

static void lagging_writer(void) {
    mode(8, 10, FOURCC('X','R','2','4'));
    consume();
    black_frame();
    for (int y = 0; y < 10; y++) {
        g_framebuffer[y * g_mode_stride + g_off_r] = 255;
        grab_now();
        grab_now(); /* duplicate must preserve the still-pending latest frame */
    }
    consume();
    for (int y = 0; y < 10; y++)
        for (int x = 0; x < 8; x++)
            assert(g_write[y * 8 + x] == (x == 0 ? 63 : 16));
}

static void rotated_fill_copies_the_inflight_frame_without_waking_workers(void) {
    for (int scale = 1; scale <= 2; scale++) {
        g_scale = scale;
        mode(1920, 1200 + 2 * scale, FOURCC('X','R','2','4'));
        black_frame();
        memset(g_framebuffer, 0x40, (size_t)g_fb_size);
        grab_now();
        consume();
        assert(count_dirty_rows(g_dirty_fill, g_chroma_rows) == g_chroma_rows);

        unsigned char *writing = g_write;
        g_write = NULL;
        g_preview_in_flight = writing;
        g_framebuffer[3 * g_mode_stride + g_off_r] = 0xff;
        unsigned int generation = g_pool_gen;
        grab_now();
        assert(g_latest_valid && g_pool_gen == generation);
        g_write = writing;
        g_preview_in_flight = NULL;

        unsigned char *full = malloc((size_t)g_packed_size);
        assert(full);
        unsigned char unchanged[g_dirty_bytes];
        memset(unchanged, 0, sizeof(unchanged));
        bgra_to_nv12(g_framebuffer, full, NULL, unchanged);
        assert(memcmp(g_latest, full, (size_t)g_packed_size) == 0);
        free(full);
        consume();
    }
    g_scale = 1;
}

static void vectorized_colour_blocks(void) {
    const unsigned formats[] = {FOURCC('X','R','2','4'), FOURCC('X','B','2','4'),
                                FOURCC('R','X','2','4'), FOURCC('B','X','2','4')};
    const unsigned char luma[] = {63, 172, 32};
    const unsigned char cb[] = {103, 41, 240}, cr[] = {240, 26, 118};
    for (int scale = 1; scale <= 4; scale++) {
        for (size_t f = 0; f < sizeof(formats) / sizeof(formats[0]); f++) {
            g_scale = scale;
            mode(66 * scale, 34 * scale, formats[f]);
            memset(g_framebuffer, 0, (size_t)g_fb_size);
            for (int y = 0; y < g_mode_h; y++) {
                for (int x = 0; x < g_mode_w; x++) {
                    int colour = (x / (2 * scale) + y / (2 * scale)) % 3;
                    int channel = colour == 0 ? g_off_r : colour == 1 ? g_off_g : g_off_b;
                    g_framebuffer[y * g_mode_stride + x * 4 + channel] = 255;
                }
            }
            grab_now(); consume();
            for (int y = 0; y < 34; y++)
                for (int x = 0; x < 66; x++)
                    assert(g_write[y * 66 + x] == luma[(x / 2 + y / 2) % 3]);
            for (int cy = 0; cy < 17; cy++) {
                for (int x = 0; x < 66; x += 2) {
                    int colour = (x / 2 + cy) % 3;
                    assert(g_write[66 * 34 + cy * 66 + x] == cb[colour]);
                    assert(g_write[66 * 34 + cy * 66 + x + 1] == cr[colour]);
                }
            }
            grab_now();
            assert(!g_latest_valid);
        }
    }
    g_scale = 1;
}

static long writer_sleeps;

static void *measured_writer(void *arg) {
    struct rusage before, after;
    assert(getrusage(RUSAGE_THREAD, &before) == 0);
    void *result = writer_thread(arg);
    assert(getrusage(RUSAGE_THREAD, &after) == 0);
    writer_sleeps = after.ru_nvcsw - before.ru_nvcsw;
    return result;
}

static void fifo_keepalive(void) {
    mode(4, 4, FOURCC('X','R','2','4'));
    black_frame();
    int fds[2];
    assert(pipe2(fds, O_NONBLOCK | O_CLOEXEC) == 0);
    g_capture_fifo_fd = fds[1];
    g_running = 1;
    grab_now(); /* with no publication, the writer needs the next real change */
    g_framebuffer[g_off_r] = 255;
    grab_now();
    pthread_t writer;
    assert(pthread_create(&writer, NULL, measured_writer, NULL) == 0);
    unsigned char bytes[4096];
    int total = 0;
    for (int i = 0; i < 40; i++) {
        grab_now();
        usleep(16667);
        ssize_t n;
        while ((n = read(fds[0], bytes, sizeof(bytes))) > 0) total += (int)n;
    }
    int frames = total / g_packed_size;
    assert(total % g_packed_size == 0);
    assert(frames >= 2 && "idle must still supply decoder keepalive frames");
    assert(frames <= 8 && "constant false damage must not drive a 60fps stream");

    memset(g_framebuffer, 255, (size_t)g_fb_size);
    long long started = now_ms();
    grab_now();
    int changed = 0;
    while (!changed && now_ms() - started < 300) {
        struct pollfd pfd = {.fd = fds[0], .events = POLLIN};
        if (poll(&pfd, 1, 20) > 0) {
            ssize_t n = read(fds[0], bytes, sizeof(bytes));
            for (ssize_t i = 0; i + g_packed_size <= n; i += g_packed_size)
                if (bytes[i] == 235) changed = 1; /* real white output */
        }
    }
    assert(changed && now_ms() - started < 100);
    printf("FIFO: %d frames during 40 unchanged grabs; real change in %lld ms\n",
           frames, now_ms() - started);

    /* An idle writer must release its buffer claim before a mode switch;
       otherwise the event loop waits a second and abandons the old buffers. */
    usleep(50000);
    long long mode_started = now_ms();
    mode(6, 4, FOURCC('X','R','2','4'));
    long long mode_ms = now_ms() - mode_started;
    fprintf(stderr, "FIFO: mode change after idle took %lld ms\n", mode_ms);
    assert(mode_ms < 500 && "idle writer must not stall mode changes");
    grab_now();
    /* Reads may combine old white frames and several new gray frames. */
    int gray_bytes = 0;
    long long gray_started = now_ms();
    while (gray_bytes < 36 && now_ms() - gray_started < 500) {
        struct pollfd new_mode = {.fd = fds[0], .events = POLLIN};
        if (poll(&new_mode, 1, 20) <= 0) continue;
        ssize_t n = read(fds[0], bytes, sizeof(bytes));
        for (ssize_t i = 0; i < n && gray_bytes < 36; i++) {
            if (!gray_bytes && bytes[i] != 37) continue;
            assert(bytes[i] == (gray_bytes < 24 ? 37 : 128)); /* 6x4 gray NV12 */
            gray_bytes++;
        }
    }
    assert(gray_bytes == 36);

    g_running = 0;
    pthread_mutex_lock(&g_swap_mutex);
    notify_writer();
    pthread_mutex_unlock(&g_swap_mutex);
    pthread_join(writer, NULL);
    fprintf(stderr, "FIFO: writer voluntarily slept %ld times\n", writer_sleeps);
    assert(writer_sleeps <= 20 && "idle writer must wait for keepalive, not every frame tick");
    close(fds[0]); close(fds[1]);
    g_capture_fifo_fd = -1;
}

static unsigned char read_preview_tag(int fd);

static void main_fifo_repeat_requires_exact_opt_in(void) {
    assert(unsetenv("USCREEN_CAPTURE_FIFO_REPEAT_V1") == 0);
    assert(unsetenv("USCREEN_SIZE_BOUND_FIFO") == 0);
    assert(!capture_fifo_repeat_requested());
    assert(setenv("USCREEN_SIZE_BOUND_FIFO", "1", 1) == 0);
    assert(!capture_fifo_repeat_requested());
    assert(setenv("USCREEN_CAPTURE_FIFO_REPEAT_V1", "true", 1) == 0);
    assert(!capture_fifo_repeat_requested());
    assert(setenv("USCREEN_CAPTURE_FIFO_REPEAT_V1", "1", 1) == 0);
    assert(capture_fifo_repeat_requested());
    assert(unsetenv("USCREEN_CAPTURE_FIFO_REPEAT_V1") == 0);
    assert(unsetenv("USCREEN_SIZE_BOUND_FIFO") == 0);
}

static void reset_main_fifo_counters(void) {
    atomic_store(&main_fifo_write_calls, 0);
    atomic_store(&main_fifo_writev_calls, 0);
    atomic_store(&main_fifo_partial_writev_calls, 0);
    atomic_store(&main_fifo_poll_calls, 0);
    atomic_store(&main_fifo_reader_polls, 0);
    atomic_store(&main_fifo_watch_opens, 0);
    atomic_store(&main_fifo_reader_timeout, 0);
    atomic_store(&main_fifo_link_wakes, 0);
    atomic_store(&main_fifo_rebind_wakes, 0);
}

static void *main_fifo_counted_writer_thread(void *arg) {
    main_fifo_counted_writer = true;
    main_fifo_first_record_done = false;
    main_fifo_first_record_bytes = 0;
    return writer_thread(arg);
}

static void read_main_fifo_payload(int fd, unsigned char *data, size_t length) {
    size_t offset = 0;
    while (offset < length) {
        struct pollfd ready = { .fd = fd, .events = POLLIN };
        assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN)
               && "tagged main FIFO payload timed out");
        ssize_t got = read(fd, data + offset, length - offset);
        assert(got > 0);
        offset += (size_t)got;
    }
}

static void assert_uniform_main_nv12(const unsigned char *frame, int width, int height,
                                     unsigned char luma) {
    size_t y_size = (size_t)width * height;
    size_t total = y_size + y_size / 2;
    for (size_t i = 0; i < total; i++)
        assert(frame[i] == (i < y_size ? luma : 128));
}

static void offer_settled_picture(const struct stat *identity, unsigned long long revision,
                                  unsigned long long expires_ms);

static void run_main_fifo_repeat_protocol(int width, int height, bool require_partial,
                                          bool delayed_reader, bool rows) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], tagged[PATH_MAX];
    int len = snprintf(dir, sizeof(dir), "%s/uscreen-main-repeat.XXXXXX", tmp ? tmp : "/tmp");
    assert(len > 0 && (size_t)len < sizeof(dir) && mkdtemp(dir));
    len = snprintf(base, sizeof(base), "%s/capture.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(base) && mkfifo(base, 0600) == 0);
    len = snprintf(tagged, sizeof(tagged), "%s.%dx%d%s", base, width, height,
                   rows ? FIFO_ROWS_SUFFIX : FIFO_REPEAT_SUFFIX);
    assert(len > 0 && (size_t)len < sizeof(tagged) && link(base, tagged) == 0);
    assert(setenv("USCREEN_SIZE_BOUND_FIFO", "1", 1) == 0);
    assert(setenv("USCREEN_CAPTURE_FIFO_REPEAT_V1", "1", 1) == 0);

    int reader = -1;
    if (!delayed_reader) {
        reader = open(tagged, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
        assert(reader >= 0);
    }
    g_fifo_path = base;
    g_scale = 1;
    atomic_store(&g_fps, 30);
    mode(width, height, FOURCC('X','R','2','4'));
    assert(!require_partial || g_packed_size > CAPTURE_FIFO_CAPACITY_LIMIT);
    size_t frame_size = (size_t)g_packed_size;
    unsigned char *frame = malloc(frame_size);
    assert(frame);
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    reset_main_fifo_counters();
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, main_fifo_counted_writer_thread, NULL) == 0);
    if (delayed_reader) {
        long long deadline = now_ms() + 1000;
        while (atomic_load(&main_fifo_reader_polls) < 4 && now_ms() < deadline)
            usleep(1000);
        unsigned int polls = atomic_load(&main_fifo_reader_polls);
        unsigned int watches = atomic_load(&main_fifo_watch_opens);
        fprintf(stderr, "Capture reader wait: polls=%u watches=%u\n", polls, watches);
        assert(polls >= 4 && watches == 1 && "reader wait must reuse the FIFO watch");

        /* Replace the base while the old size link still refers to its inode. */
        char next[PATH_MAX];
        len = snprintf(next, sizeof(next), "%s/next.fifo", dir);
        assert(len > 0 && (size_t)len < sizeof(next) && mkfifo(next, 0600) == 0);
        assert(rename(next, base) == 0 && unlink(tagged) == 0 && link(base, tagged) == 0);
        deadline = now_ms() + 1000;
        while (atomic_load(&main_fifo_watch_opens) == watches && now_ms() < deadline)
            usleep(1000);
        assert(atomic_load(&main_fifo_watch_opens) > watches && "reader wait must rebind the replaced FIFO");
        reader = open(tagged, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
        assert(reader >= 0);
    }

    assert(read_preview_tag(reader) == 0 && "first main-FIFO repeat record must be full");
    read_main_fifo_payload(reader, frame, frame_size);
    assert_uniform_main_nv12(frame, width, height, 235);
    int writes = atomic_load(&main_fifo_write_calls);
    int writevs = atomic_load(&main_fifo_writev_calls);
    int partials = atomic_load(&main_fifo_partial_writev_calls);
    int polls = atomic_load(&main_fifo_poll_calls);
    fprintf(stderr, "Main FIFO %s full record: write=%d writev=%d partial-writev=%d POLLOUT-poll-after-first-byte=%d\n",
            require_partial ? "partial" : "small", writes, writevs, partials, polls);
    if (require_partial) {
        assert(writevs == 1 && partials == 1 && polls > 0
               && "bounded pipe must partially accept the tagged full-record writev");
    } else {
        assert(writevs == 1 && writes == 0 && partials == 0 && polls == 0
               && "tag and initial NV12 bytes should share one writev without a poll between them");
    }
    assert(read_preview_tag(reader) == 1 && "idle main-FIFO record must be one-byte repeat");

    if (rows) {
        const int row = height / 2 - 1;
        /* The white prefix changes in RGB but still rounds to the same NV12. */
        for (int y = 0; y < 2 * row; y++) {
            unsigned char *line = g_framebuffer + (size_t)y * g_mode_stride;
            for (int x = 0; x < width; x++) line[4 * x + g_off_b] = 254;
        }
        memset(g_framebuffer + 2 * row * (size_t)g_mode_stride, 0, 2 * (size_t)g_mode_stride);
        grab_now();
        unsigned char tag;
        do { tag = read_preview_tag(reader); } while (tag == 1);
        assert(tag == 2 && "the NV12-equal prefix must not force a full capture record");
        unsigned char header[5];
        read_main_fifo_payload(reader, header, sizeof(header));
        const unsigned char expected[] = { 1, (unsigned char)(row >> 8), (unsigned char)row, 0, 1 };
        assert(memcmp(header, expected, sizeof(expected)) == 0);
        unsigned char payload[3 * width];
        read_main_fifo_payload(reader, payload, sizeof(payload));
        for (int i = 0; i < 3 * width; i++) assert(payload[i] == (i < 2 * width ? 16 : 128));

        /* These disjoint RGB changes still round to white. Only the newly
           black first pair belongs in the second row record. */
        memset(g_framebuffer, 0, 2 * (size_t)g_mode_stride);
        for (int cy = 2; cy < row; cy += 2) {
            for (int y = 2 * cy; y < 2 * cy + 2; y++) {
                unsigned char *line = g_framebuffer + (size_t)y * g_mode_stride;
                for (int x = 0; x < width; x++) line[4 * x + g_off_b] = 255;
            }
        }
        grab_now();
        do { tag = read_preview_tag(reader); } while (tag == 1);
        assert(tag == 2 && "NV12-equal later runs must not force a full capture record");
        read_main_fifo_payload(reader, header, sizeof(header));
        const unsigned char second[] = { 1, 0, 0, 0, 1 };
        assert(memcmp(header, second, sizeof(second)) == 0);
        read_main_fifo_payload(reader, payload, sizeof(payload));
        for (int i = 0; i < 3 * width; i++) assert(payload[i] == (i < 2 * width ? 16 : 128));

        /* A contiguous dirty run covers nearly the whole screen. Only
           its first pair changes in NV12. */
        memset(g_framebuffer, 128, 2 * (size_t)g_mode_stride);
        for (int y = 2; y < 2 * row; y++) {
            unsigned char *line = g_framebuffer + (size_t)y * g_mode_stride;
            for (int x = 0; x < width; x++) line[4 * x + g_off_b] ^= 1;
        }
        grab_now();
        do { tag = read_preview_tag(reader); } while (tag == 1);
        assert(tag == 2 && "an NV12-equal tail must not force a full capture record");
        read_main_fifo_payload(reader, header, sizeof(header));
        assert(memcmp(header, second, sizeof(second)) == 0);
        read_main_fifo_payload(reader, payload, sizeof(payload));
        for (int i = 0; i < 3 * width; i++) assert(payload[i] == (i < 2 * width ? 126 : 128));

        /* Changes at both ends of a broad RGB run leave its NV12 middle
           identical to the last picture. */
        memset(g_framebuffer, 0, 2 * (size_t)g_mode_stride);
        for (int y = 2; y < 2 * row; y++) {
            unsigned char *line = g_framebuffer + (size_t)y * g_mode_stride;
            for (int x = 0; x < width; x++) line[4 * x + g_off_b] ^= 1;
        }
        memset(g_framebuffer + 2 * row * (size_t)g_mode_stride, 128, 2 * (size_t)g_mode_stride);
        grab_now();
        do { tag = read_preview_tag(reader); } while (tag == 1);
        assert(tag == 2 && "the NV12-equal interior must not force a full capture record");
        unsigned char split[9];
        read_main_fifo_payload(reader, split, sizeof(split));
        const unsigned char expected_split[] = { 2, 0, 0, 0, 1, 0, 16, 0, 4 };
        assert(memcmp(split, expected_split, sizeof(split)) == 0);
        read_main_fifo_payload(reader, payload, sizeof(payload));
        for (int i = 0; i < 3 * width; i++) assert(payload[i] == (i < 2 * width ? 16 : 128));
        read_main_fifo_payload(reader, frame, 12 * width);
        for (int i = 0; i < 12 * width; i++)
            assert(frame[i] == (i < 6 * width ? 235 : i < 8 * width ? 126 : 128));
    }

    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    long long deadline = now_ms() + 1000;
    for (;;) {
        assert(now_ms() < deadline && "changed pixels must produce a full tagged record");
        unsigned char tag = read_preview_tag(reader);
        if (tag == 1) continue;
        assert(tag == 0);
        read_main_fifo_payload(reader, frame, frame_size);
        assert_uniform_main_nv12(frame, width, height, 16);
        break;
    }

    if (rows) {
        struct stat original;
        assert(fstat(reader, &original) == 0);
        offer_settled_picture(&original, 6, now_ms() + 2500);
        struct pollfd ready = { .fd = reader, .events = POLLIN };
        assert(poll(&ready, 1, 550) == 0 && "the row update must advance the settled revision");
        assert(read_preview_tag(reader) == 1);

        char next[PATH_MAX];
        len = snprintf(next, sizeof(next), "%s/next.fifo", dir);
        assert(len > 0 && (size_t)len < sizeof(next) && mkfifo(next, 0600) == 0);
        assert(rename(next, base) == 0 && unlink(tagged) == 0 && link(base, tagged) == 0);
        int new_reader = open(tagged, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
        assert(new_reader >= 0);
        assert(close(reader) == 0);
        reader = new_reader;
        assert(read_preview_tag(reader) == 0);
        read_main_fifo_payload(reader, frame, frame_size);
        assert_uniform_main_nv12(frame, width, height, 16);

        struct stat replacement;
        assert(fstat(reader, &replacement) == 0 && !same_fifo_inode(&original, &replacement));
        ready.fd = reader;
        offer_settled_picture(&original, 1, now_ms() + 2500);
        assert(poll(&ready, 1, 350) == 1 && read_preview_tag(reader) == 1);
        const long long confirmed = now_ms();
        offer_settled_picture(&replacement, 1, confirmed + 2500);
        assert(poll(&ready, 1, 550) == 0 && "a reopened tagged FIFO must accept revision one");
        assert(read_preview_tag(reader) == 1);
        fprintf(stderr, "Reopened tagged FIFO quiet repeat: %lld ms\n", now_ms() - confirmed);
        apply_capture_controls((const unsigned char[]){0}, 1, 0);
    }

    g_running = 0;
    pthread_mutex_lock(&g_swap_mutex);
    notify_writer();
    pthread_mutex_unlock(&g_swap_mutex);
    pthread_join(writer, NULL);
    if (g_capture_fifo_fd >= 0) close(g_capture_fifo_fd);
    g_capture_fifo_fd = -1;
    close(reader);
    g_fifo_path = NULL;
    assert(unsetenv("USCREEN_CAPTURE_FIFO_REPEAT_V1") == 0);
    assert(unsetenv("USCREEN_SIZE_BOUND_FIFO") == 0);
    assert(unlink(tagged) == 0 && unlink(base) == 0 && rmdir(dir) == 0);
    free(frame);
}

static void main_fifo_repeat_protocol(void) {
    run_main_fifo_repeat_protocol(4, 4, false, false, false);
    run_main_fifo_repeat_protocol(64, 40, false, false, true);
}

static void main_fifo_repeat_partial_writev_preserves_records(void) {
    run_main_fifo_repeat_protocol(1024, 700, true, false, false);
}

struct blocking_fifo_reader {
    const char *path;
    int fd;
};

static void *open_blocking_fifo_reader(void *arg) {
    struct blocking_fifo_reader *reader = arg;
    reader->fd = open(reader->path, O_RDONLY | O_CLOEXEC);
    return NULL;
}

static void parked_capture_waits_for_current_size_link(bool repeat, bool mode_events) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], next[PATH_MAX], alias[PATH_MAX];
    int len = snprintf(dir, sizeof(dir), "%s/uscreen-parked-fifo.XXXXXX", tmp ? tmp : "/tmp");
    assert(len > 0 && (size_t)len < sizeof(dir) && mkdtemp(dir));
    len = snprintf(base, sizeof(base), "%s/capture.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(base) && mkfifo(base, 0600) == 0);
    len = snprintf(alias, sizeof(alias), "%s.8x4%s", base, repeat ? FIFO_REPEAT_SUFFIX : "");
    assert(len > 0 && (size_t)len < sizeof(alias) && link(base, alias) == 0);
    len = snprintf(next, sizeof(next), "%s/next.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(next) && mkfifo(next, 0600) == 0 && rename(next, base) == 0);
    assert(setenv("USCREEN_SIZE_BOUND_FIFO", "1", 1) == 0);
    assert(setenv("USCREEN_CAPTURE_FIFO_REPEAT_V1", repeat ? "1" : "0", 1) == 0);

    g_fifo_path = base;
    g_scale = 1;
    if (mode_events) {
        g_capture_rebind_event = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        assert(g_capture_rebind_event >= 0);
    }
    mode(8, 4, FOURCC('X','R','2','4'));
    eventfd_t count;
    if (mode_events) assert(eventfd_read(g_capture_rebind_event, &count) == 0 || errno == EAGAIN);
    memset(g_framebuffer, repeat ? 0 : 255, (size_t)g_fb_size);
    grab_now();
    reset_main_fifo_counters();
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, main_fifo_counted_writer_thread, NULL) == 0);
    long long deadline = now_ms() + 1000;
    while (atomic_load(&main_fifo_reader_polls) == 0 && now_ms() < deadline) usleep(1000);
    int parked_timeout = atomic_load(&main_fifo_reader_timeout);
    unsigned int start_polls = atomic_load(&main_fifo_reader_polls);
    usleep(600000);
    unsigned int idle_polls = atomic_load(&main_fifo_reader_polls) - start_polls;
    fprintf(stderr, "Parked capture %s: poll timeout=%d ms, retries=%u in 600 ms\n",
            repeat ? "tagged" : "raw", parked_timeout, idle_polls);
    if (mode_events) {
        assert(parked_timeout == -1 && idle_polls == 0
            && "the stale size link must wait without a retry timer");
    } else {
        assert(parked_timeout == 250 && "the timer must remain usable without mode events");
    }

    assert(unlink(alias) == 0 && link(base, alias) == 0);
    int fd;
    if (repeat) {
        fd = open(alias, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
        assert(fd >= 0 && read_preview_tag(fd) == 0);
    } else {
        deadline = now_ms() + 1000;
        while (atomic_load(&main_fifo_reader_timeout) != 50 && now_ms() < deadline) usleep(1000);
        assert(atomic_load(&main_fifo_reader_timeout) == 50 && "a bound legacy FIFO needs the short retry");
        struct blocking_fifo_reader reader = { .path = alias, .fd = -1 };
        pthread_t opening;
        assert(pthread_create(&opening, NULL, open_blocking_fifo_reader, &reader) == 0);
        struct timespec until;
        assert(clock_gettime(CLOCK_REALTIME, &until) == 0);
        until.tv_sec++;
        assert(pthread_timedjoin_np(opening, NULL, &until) == 0 && reader.fd >= 0);
        fd = reader.fd;
    }
    unsigned char frame[8 * 4 * 3 / 2];
    read_main_fifo_payload(fd, frame, sizeof(frame));
    assert_uniform_main_nv12(frame, 8, 4, repeat ? 16 : 235);
    assert(atomic_load(&main_fifo_link_wakes) > 0 && "the current size link must wake the parked writer");

    stop_writer();
    assert(pthread_join(writer, NULL) == 0);
    if (g_capture_rebind_event >= 0) close(g_capture_rebind_event);
    g_capture_rebind_event = -1;
    if (g_capture_fifo_fd >= 0) close(g_capture_fifo_fd);
    g_capture_fifo_fd = -1;
    close(fd);
    g_fifo_path = NULL;
    assert(unsetenv("USCREEN_CAPTURE_FIFO_REPEAT_V1") == 0);
    assert(unsetenv("USCREEN_SIZE_BOUND_FIFO") == 0);
    assert(unlink(alias) == 0 && unlink(base) == 0 && rmdir(dir) == 0);
}

static void parked_capture_wakes_for_mode_and_shutdown(void) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX];
    int len = snprintf(dir, sizeof(dir), "%s/uscreen-parked-mode.XXXXXX", tmp ? tmp : "/tmp");
    assert(len > 0 && (size_t)len < sizeof(dir) && mkdtemp(dir));
    len = snprintf(base, sizeof(base), "%s/capture.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(base) && mkfifo(base, 0600) == 0);
    assert(setenv("USCREEN_SIZE_BOUND_FIFO", "1", 1) == 0);
    g_fifo_path = base;
    g_scale = 1;
    g_capture_rebind_event = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    assert(g_capture_rebind_event >= 0);
    mode(8, 4, FOURCC('X','R','2','4'));
    eventfd_t count;
    assert(eventfd_read(g_capture_rebind_event, &count) == 0 || errno == EAGAIN);
    reset_main_fifo_counters();
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, main_fifo_counted_writer_thread, NULL) == 0);
    long long deadline = now_ms() + 1000;
    while (atomic_load(&main_fifo_reader_polls) == 0 && now_ms() < deadline) usleep(1000);
    assert(atomic_load(&main_fifo_reader_timeout) == -1);

    mode(16, 8, FOURCC('X','R','2','4'));
    deadline = now_ms() + 1000;
    while (atomic_load(&main_fifo_reader_polls) < 2 && now_ms() < deadline) usleep(1000);
    assert(atomic_load(&main_fifo_rebind_wakes) == 1 && "mode change must wake the parked writer");
    assert(atomic_load(&main_fifo_reader_polls) >= 2 && atomic_load(&main_fifo_reader_timeout) == -1);

    stop_writer();
    struct timespec until;
    assert(clock_gettime(CLOCK_REALTIME, &until) == 0);
    until.tv_sec++;
    assert(pthread_timedjoin_np(writer, NULL, &until) == 0);
    fprintf(stderr, "Parked capture woke for mode change and shutdown\n");
    close(g_capture_rebind_event);
    g_capture_rebind_event = -1;
    g_fifo_path = NULL;
    assert(unsetenv("USCREEN_SIZE_BOUND_FIFO") == 0);
    assert(unlink(base) == 0 && rmdir(dir) == 0);
}

static void main_fifo_repeat_open_selection(void) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], raw[PATH_MAX], tagged[PATH_MAX];
    int len = snprintf(dir, sizeof(dir), "%s/uscreen-main-repeat-open.XXXXXX", tmp ? tmp : "/tmp");
    assert(len > 0 && (size_t)len < sizeof(dir) && mkdtemp(dir));
    len = snprintf(base, sizeof(base), "%s/capture.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(base) && mkfifo(base, 0600) == 0);
    len = snprintf(raw, sizeof(raw), "%s.4x4", base);
    assert(len > 0 && (size_t)len < sizeof(raw) && link(base, raw) == 0);
    len = snprintf(tagged, sizeof(tagged), "%s%s", raw, FIFO_REPEAT_SUFFIX);
    assert(len > 0 && (size_t)len < sizeof(tagged) && mkfifo(tagged, 0600) == 0);
    g_fifo_path = base;

    int raw_reader = open(raw, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    int stale_tagged_reader = open(tagged, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(raw_reader >= 0 && stale_tagged_reader >= 0);
    struct stat identity;
    enum capture_fifo_format format = CAPTURE_REPEAT;
    bool waiting_for_link;
    int fd = try_open_fifo(4, 4, true, NULL, &identity, &format, &waiting_for_link);
    struct stat base_identity, opened_identity;
    assert(fd >= 0 && format == CAPTURE_RAW && "stale tagged alias must fall back to current raw alias");
    assert(!waiting_for_link);
    assert(lstat(base, &base_identity) == 0 && fstat(fd, &opened_identity) == 0);
    assert(same_fifo_inode(&base_identity, &opened_identity));
    close(fd);

    assert(unlink(tagged) == 0 && link(base, tagged) == 0);
    fd = try_open_fifo(4, 4, true, NULL, &identity, &format, &waiting_for_link);
    assert(fd < 0 && !waiting_for_link && "two current aliases make protocol ambiguous");

    assert(close(raw_reader) == 0 && close(stale_tagged_reader) == 0);
    assert(unlink(raw) == 0 && mkfifo(raw, 0600) == 0);
    int stale_raw_reader = open(raw, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(stale_raw_reader >= 0);
    fd = try_open_fifo(4, 4, true, NULL, &identity, &format, &waiting_for_link);
    assert(fd < 0 && "valid tagged FIFO without reader must not fall through to stale raw FIFO");
    unsigned char byte;
    ssize_t n = read(stale_raw_reader, &byte, 1);
    assert(n == 0 || (n < 0 && errno == EAGAIN));

    close(stale_raw_reader);
    assert(unlink(raw) == 0 && unlink(tagged) == 0 && unlink(base) == 0 && rmdir(dir) == 0);
    g_fifo_path = NULL;
}

static void fifo_reopen_replays_static_frame(void) {
    apply_capture_controls((const unsigned char[]){244}, 1, 0);
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], path[PATH_MAX];
    int len = snprintf(dir, sizeof(dir), "%s/uscreen-fifo.XXXXXX", tmp ? tmp : "/tmp");
    assert(len > 0 && (size_t)len < sizeof(dir) && mkdtemp(dir));
    len = snprintf(path, sizeof(path), "%s/capture.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(path) && mkfifo(path, 0600) == 0);

    int next_reader = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(next_reader >= 0);

    int original[2];
    assert(pipe2(original, O_CLOEXEC) == 0);
    mode(4, 4, FOURCC('X','R','2','4'));
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    g_fifo_path = path;
    g_capture_fifo_fd = original[1];
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);

    unsigned char first[24], replay[24];
    assert(g_packed_size == (int)sizeof(first));
    struct pollfd ready = { .fd = original[0], .events = POLLIN };
    assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
    assert(read(original[0], first, sizeof(first)) == (ssize_t)sizeof(first));
    assert(first[0] == 235);
    assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
    assert(read(original[0], first, sizeof(first)) == (ssize_t)sizeof(first));
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
    assert(read(original[0], first, sizeof(first)) == (ssize_t)sizeof(first));
    assert(first[0] == 16);  /* The old reader now has an armed repeat. */
    long long start = now_ms();
    close(original[0]);

    ready.fd = next_reader;
    assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
    assert(read(next_reader, replay, sizeof(replay)) == (ssize_t)sizeof(replay));
    long long replay_ms = now_ms() - start;
    assert(memcmp(first, replay, sizeof(first)) == 0);
    assert(poll(&ready, 1, 150) == 0 && "the replacement starts on the normal timer");

    g_running = 0;
    pthread_mutex_lock(&g_swap_mutex);
    notify_writer();
    pthread_mutex_unlock(&g_swap_mutex);
    pthread_join(writer, NULL);
    close(g_capture_fifo_fd);
    g_capture_fifo_fd = -1;
    g_fifo_path = NULL;
    apply_capture_controls((const unsigned char[]){245}, 1, 0);
    close(next_reader);
    assert(unlink(path) == 0 && rmdir(dir) == 0);
    fprintf(stderr, "FIFO: previous reader closed to static replay took %lld ms\n", replay_ms);
    assert(replay_ms < 120 && "reader loss must wake the writer before its keepalive");
}

static void no_reference_memory(void) {
    mode(4, 4, FOURCC('X','R','2','4'));
    black_frame();
    free(g_reference_frame);
    g_reference_frame = NULL; /* optional cache unavailable, as after malloc failure */
    grab_now();
    assert(first_changed_capture_row() == g_chroma_rows);
    consume();
    assert(g_write[0] == 16);
    g_framebuffer[g_off_r] = 255;
    grab_now();
    assert(first_changed_capture_row() == 0);
    consume();
    assert(g_write[0] == 63);
}

static void packed_dirty_rows_match_a_full_comparison(void) {
    uint32_t random = 1;
    for (int scale = 1; scale <= 2; scale++) {
        int width = 37 + 2 * scale, height = 41 + 2 * scale;
        g_scale = scale;
        mode(width, height, FOURCC('X','R','2','4'));
        assert(g_out_w == (width / scale & ~1) && g_out_h == (height / scale & ~1));
        black_frame();
        int equal = 0, changed = 0;
        for (int i = 0; i < 400; i++) {
            if (i == 200) {
                /* The same stride can return with the red and blue bytes swapped. */
                mode(width, height, FOURCC('X','B','2','4'));
            }
            if (!(i % 4)) memset(g_framebuffer, 0, (size_t)g_fb_size);
            random = random * 1664525u + 1013904223u;
            int y = (int)(random >> 24) % (g_out_h * scale);
            int x = (int)((random >> 16) & 255) % (g_out_w * scale);
            g_framebuffer[(size_t)y * g_mode_stride + 4 * x + g_off_b] = (i % 5 == 0 ? 255 : 1);
            grab_now();
            if (!g_latest_valid) continue;
            bool differs = memcmp(g_latest, g_write, (size_t)g_packed_size) != 0;
            int first = first_changed_capture_row();
            assert((first < g_chroma_rows) == differs);
            for (int cy = 0; cy < first; cy++) {
                const size_t offset = (size_t)cy * g_out_w;
                const size_t uv = (size_t)g_out_w * g_out_h + offset;
                assert(memcmp(g_latest + 2 * offset, g_write + 2 * offset, (size_t)2 * g_out_w) == 0);
                assert(memcmp(g_latest + uv, g_write + uv, (size_t)g_out_w) == 0);
            }
            if (differs) changed++;
            else equal++;
            if (!(random & 3)) consume();  /* Leave other frames queued across subsequent grabs. */
        }
        assert(equal > 50 && changed > 25);
    }
    g_scale = 1;
}

static FILE *capture_metadata_stdout(int *saved_stdout);
static void restore_metadata_stdout(FILE *lines, int saved_stdout);
static size_t fill_stdout_pipe(void);
static void drain_stdout_filler(FILE *lines, size_t remaining);

static void stalled_fifo_releases_the_writer(bool dated, bool tagged) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], path[PATH_MAX], next[PATH_MAX], sized[PATH_MAX];
    int len = snprintf(dir, sizeof(dir), "%s/uscreen-stall.XXXXXX", tmp ? tmp : "/tmp");
    assert(len > 0 && (size_t)len < sizeof(dir) && mkdtemp(dir));
    len = snprintf(path, sizeof(path), "%s/capture.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(path) && mkfifo(path, 0600) == 0);
    len = snprintf(next, sizeof(next), "%s/replacement.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(next) && mkfifo(next, 0600) == 0);

    int reader = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    int closed = inotify_init1(IN_CLOEXEC);
    assert(reader >= 0 && closed >= 0 && inotify_add_watch(closed, path, IN_CLOSE_WRITE) >= 0);
    /* Both status formats run in the same process. Start with fresh pixels. */
    mode(4, 4, FOURCC('X','R','2','4'));
    mode(1920, 1200, FOURCC('X','R','2','4'));
    if (dated) {
        len = snprintf(sized, sizeof(sized), "%s.%dx%d%s", path, g_out_w, g_out_h,
                       tagged ? FIFO_REPEAT_SUFFIX : "");
        assert(len > 0 && (size_t)len < sizeof(sized) && link(path, sized) == 0);
        assert(setenv("USCREEN_SIZE_BOUND_FIFO", "1", 1) == 0);
        assert(setenv("USCREEN_CAPTURE_FIFO_STATUS_V2", "1", 1) == 0);
    }
    if (tagged)
        assert(setenv("USCREEN_CAPTURE_FIFO_REPEAT_V1", "1", 1) == 0);
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    int saved_stdout;
    FILE *lines = capture_metadata_stdout(&saved_stdout);
    size_t filler_bytes = fill_stdout_pipe();
    g_fifo_path = path;
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);

    struct pollfd ready = { .fd = reader, .events = POLLIN };
    assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
    long long started = now_ms();
    ready.fd = closed;
    int event = poll(&ready, 1, 650);
    long long stalled_ms = now_ms() - started;
    fprintf(stderr, "FIFO: stalled reader produced close event %d after %lld ms\n", event, stalled_ms);
    assert(event == 1 && (ready.revents & POLLIN));

    /* The old reader stays open. It must receive EOF after the unwritten
       part was abandoned, rather than receiving the start of another frame. */
    usleep(120000); /* allow more than two reopen attempts on the old path */
    unsigned char bytes[65536];
    ssize_t n;
    size_t total = 0;
    while ((n = read(reader, bytes, sizeof(bytes))) > 0) total += (size_t)n;
    assert(n == 0 && total > 0 && total < (size_t)g_packed_size);

    /* A full status pipe must neither delay the FIFO close nor lose the
       only notification that tells the host which old inode to rotate. */
    struct stat identity;
    assert(fstat(reader, &identity) == 0);
    drain_stdout_filler(lines, filler_bytes);
    ready.fd = fileno(lines);
    assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
    char line[128];
    uintmax_t dev, ino, old_opened;
    assert(fgets(line, sizeof(line), lines));
    if (dated) {
        assert(sscanf(line, "CAPTURE_FIFO_STALLED_V2 %ju %ju %ju", &dev, &ino, &old_opened) == 3);
        assert(old_opened > 0);
    } else {
        assert(sscanf(line, "CAPTURE_FIFO_STALLED %ju %ju", &dev, &ino) == 2);
    }
    assert(dev == (uintmax_t)identity.st_dev && ino == (uintmax_t)identity.st_ino);

    int replacement = open(next, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(replacement >= 0 && rename(next, path) == 0);
    if (dated) {
        assert(unlink(sized) == 0 && link(path, sized) == 0);
    }
    total = 0;
    size_t record_size = (size_t)g_packed_size + (tagged ? 1 : 0);
    long long deadline = now_ms() + 1500;
    ready.fd = replacement;
    while (total < record_size && now_ms() < deadline) {
        if (poll(&ready, 1, 100) != 1 || !(ready.revents & POLLIN)) continue;
        n = read(replacement, bytes, sizeof(bytes));
        if (n <= 0) continue;
        for (ssize_t i = 0; i < n; i++, total++) {
            if (tagged && total == 0) {
                assert(bytes[i] == 0); /* A fresh writer begins with a full record. */
            } else {
                size_t pixel = total - (tagged ? 1 : 0);
                assert(bytes[i] == (pixel < 1920 * 1200 ? 235 : 128));
            }
        }
    }
    assert(total == record_size);
    if (dated) {
        ready.fd = fileno(lines);
        assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
        uintmax_t new_opened;
        assert(fgets(line, sizeof(line), lines));
        assert(sscanf(line, "CAPTURE_FIFO_PROGRESS_V2 %ju %ju %ju", &dev, &ino, &new_opened) == 3);
        assert(fstat(replacement, &identity) == 0);
        assert(dev == (uintmax_t)identity.st_dev && ino == (uintmax_t)identity.st_ino);
        assert(new_opened > old_opened);
    }
    g_running = 0;
    pthread_mutex_lock(&g_swap_mutex);
    notify_writer();
    pthread_mutex_unlock(&g_swap_mutex);
    pthread_join(writer, NULL);
    close(g_capture_fifo_fd);
    g_capture_fifo_fd = -1;
    g_fifo_path = NULL;
    close(closed);
    close(reader);
    close(replacement);
    restore_metadata_stdout(lines, saved_stdout);
    if (dated) {
        assert(unsetenv("USCREEN_SIZE_BOUND_FIFO") == 0);
        assert(unsetenv("USCREEN_CAPTURE_FIFO_STATUS_V2") == 0);
        assert(unlink(sized) == 0);
    }
    if (tagged)
        assert(unsetenv("USCREEN_CAPTURE_FIFO_REPEAT_V1") == 0);
    assert(unlink(path) == 0 && rmdir(dir) == 0);
}

static void run_late_writer_deadline_case(bool drain_after_expiry) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], path[PATH_MAX];
    int len = snprintf(dir, sizeof(dir), "%s/uscreen-late-writer.XXXXXX", tmp ? tmp : "/tmp");
    assert(len > 0 && (size_t)len < sizeof(dir) && mkdtemp(dir));
    len = snprintf(path, sizeof(path), "%s/capture.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(path) && mkfifo(path, 0600) == 0);

    int reader = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(reader >= 0);
    mode(1920, 1200, FOURCC('X','R','2','4'));
    if (g_latest_valid) consume();
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    unsigned char expected_y = 235;
    if (!g_latest_valid) {
        memset(g_framebuffer, 0, (size_t)g_fb_size);
        grab_now();
        expected_y = 16;
    }
    assert(g_latest_valid);
    capture_fixture_reader = reader;
    capture_fixture_rescued = malloc((size_t)g_packed_size);
    assert(capture_fixture_rescued);
    capture_fixture_rescued_size = 0;
    atomic_store(&capture_fixture_now_ms, 10000);
    atomic_store(&capture_fixture_write_count, 0);
    atomic_store(&capture_fixture_rescue_done, false);
    atomic_store(&capture_fixture_drain_on_expiry, drain_after_expiry);
    int saved_stdout;
    FILE *lines = capture_metadata_stdout(&saved_stdout);
    g_fifo_path = path;
    g_running = 1;

    pthread_t writer;
    assert(pthread_create(&writer, NULL, capture_writer_with_fixture_clock, NULL) == 0);
    long long wait_until = now_ms() + 1000;
    while (!atomic_load(&capture_fixture_rescue_done) && now_ms() < wait_until) usleep(1000);
    if (!atomic_load(&capture_fixture_rescue_done))
        fprintf(stderr, "late writer fixture did not reach first partial write: writes=%d fd=%d latest=%d grab_us=%lld buffers_ready=%d running=%d\n",
                atomic_load(&capture_fixture_write_count), g_capture_fifo_fd, g_latest_valid,
                g_latest_grab_us, g_buffers_ready, g_running);
    assert(atomic_load(&capture_fixture_rescue_done));
    struct stat identity;
    assert(fstat(reader, &identity) == 0);

    if (drain_after_expiry) {
        assert(capture_fixture_rescued_size > 0 && capture_fixture_rescued_size < (size_t)g_packed_size);
        size_t total = capture_fixture_rescued_size;
        long long deadline = now_ms() + 1500;
        struct pollfd ready = { .fd = reader, .events = POLLIN };
        while (total < (size_t)g_packed_size && now_ms() < deadline) {
            if (poll(&ready, 1, 50) != 1 || !(ready.revents & POLLIN)) continue;
            ssize_t n = read(reader, capture_fixture_rescued + total, (size_t)g_packed_size - total);
            if (n > 0) total += (size_t)n;
            else break;
        }

        g_running = 0;
        pthread_mutex_lock(&g_swap_mutex);
        notify_writer();
        pthread_mutex_unlock(&g_swap_mutex);
        pthread_join(writer, NULL);
        assert(total == (size_t)g_packed_size && "late writer must finish a healthy frame after the FIFO becomes writable");
        for (size_t i = 0; i < total; i++)
            assert(capture_fixture_rescued[i] == (i < (size_t)1920 * 1200 ? expected_y : 128));
        struct stat still_open;
        assert(g_capture_fifo_fd >= 0 && fstat(g_capture_fifo_fd, &still_open) == 0);
        assert(still_open.st_dev == identity.st_dev && still_open.st_ino == identity.st_ino);
        char status[256];
        while (fgets(status, sizeof(status), lines)) {
            uintmax_t dev, ino;
            assert(sscanf(status, "CAPTURE_FIFO_STALLED %ju %ju", &dev, &ino) != 2);
        }
        clearerr(lines);
    } else {
        struct pollfd ready = { .fd = fileno(lines), .events = POLLIN };
        assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
        char line[128];
        uintmax_t dev, ino;
        assert(fgets(line, sizeof(line), lines));
        assert(sscanf(line, "CAPTURE_FIFO_STALLED %ju %ju", &dev, &ino) == 2);
        assert(dev == (uintmax_t)identity.st_dev && ino == (uintmax_t)identity.st_ino);

        size_t partial = 0;
        unsigned char buffer[65536];
        ssize_t n;
        do {
            n = read(reader, buffer, sizeof(buffer));
            if (n > 0) partial += (size_t)n;
        } while (n > 0);
        assert(n == 0 && partial > 0 && partial < (size_t)g_packed_size);

        g_running = 0;
        pthread_mutex_lock(&g_swap_mutex);
        notify_writer();
        pthread_mutex_unlock(&g_swap_mutex);
        pthread_join(writer, NULL);
    }

    if (g_capture_fifo_fd >= 0) close(g_capture_fifo_fd);
    g_capture_fifo_fd = -1;
    g_fifo_path = NULL;
    capture_fixture_reader = -1;
    free(capture_fixture_rescued);
    capture_fixture_rescued = NULL;
    close(reader);
    restore_metadata_stdout(lines, saved_stdout);
    assert(unlink(path) == 0 && rmdir(dir) == 0);
}

static void late_writer_rechecks_for_progress_after_deadline(void) {
    run_late_writer_deadline_case(true);
}

static void expired_final_write_quarantines_partial_fifo(void) {
    run_late_writer_deadline_case(false);
}

static unsigned char read_test_frame(int fd) {
    struct pollfd ready = { .fd = fd, .events = POLLIN };
    unsigned char nv12[24];
    assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
    assert(read(fd, nv12, sizeof(nv12)) == (ssize_t)sizeof(nv12));
    return nv12[0];
}

static void offer_settled_picture(const struct stat *identity, unsigned long long revision,
                                  unsigned long long expires_ms) {
    char octal[89];
    assert(snprintf(octal, sizeof(octal), "%022llo%022llo%022llo%022llo",
                    (unsigned long long)identity->st_dev,
                    (unsigned long long)identity->st_ino, revision, expires_ms) == 88);
    unsigned char controls[89] = {247};
    for (size_t i = 0; i < 88; i++)
        controls[i + 1] = 248 + (octal[i] - '0');
    apply_capture_controls(controls, 32, 0);
    apply_capture_controls(controls + 32, 32, 0);
    apply_capture_controls(controls + 64, 25, 0);
}

static void quantized_rgb_changes_do_not_write_a_new_nv12_frame(void) {
    const unsigned int fps = atomic_load(&g_fps);
    apply_capture_controls((const unsigned char[]){30}, 1, 0);
    mode(8, 4, FOURCC('X','R','2','4'));
    int pipes[2];
    assert(pipe2(pipes, O_NONBLOCK | O_CLOEXEC) == 0);
    struct stat identity;
    assert(fstat(pipes[1], &identity) == 0);
    g_capture_fifo_fd = pipes[1];
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);
    struct pollfd ready = { .fd = pipes[0], .events = POLLIN };
    unsigned char frame[48];
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    assert(poll(&ready, 1, 1000) == 1);
    assert(read(pipes[0], frame, sizeof(frame)) == (ssize_t)sizeof(frame) && frame[0] == 16 && frame[32] == 128);
    offer_settled_picture(&identity, 1, now_ms() + 2500);

    atomic_store(&quantized_fifo_polls, 0);
    atomic_store(&quantized_fifo_to_count, pipes[1]);
    g_framebuffer[g_off_b] = 1;
    grab_now();
    assert(poll(&ready, 1, 150) == 0 && "this RGB change left the packed Y and UV unchanged");
    atomic_store(&quantized_fifo_to_count, -1);
    assert(atomic_load(&quantized_fifo_polls) == 0 && "identical NV12 need not poll for FIFO space");

    /* A real chroma change with the same luma must still be sent. */
    for (int y = 0; y < 2; y++) {
        for (int x = 0; x < 2; x++)
            g_framebuffer[y * g_mode_stride + x * 4 + g_off_b] = 7;
    }
    grab_now();
    assert(poll(&ready, 1, 150) == 1);
    assert(read(pipes[0], frame, sizeof(frame)) == (ssize_t)sizeof(frame));
    assert(frame[0] == 16 && frame[32] == 131);

    g_running = 0;
    notify_writer();
    assert(pthread_join(writer, NULL) == 0);
    close(pipes[0]);
    close(pipes[1]);
    g_capture_fifo_fd = -1;
    apply_capture_controls((const unsigned char[]){(unsigned char)fps}, 1, 0);
}

static void settled_fifo_waits_longer_only_for_the_current_picture(void) {
    const unsigned int fps = atomic_load(&g_fps);
    apply_capture_controls((const unsigned char[]){30, 244}, 2, 0);
    mode(2, 8, FOURCC('X','R','2','4'));
    int pipes[2];
    assert(pipe2(pipes, O_NONBLOCK | O_CLOEXEC) == 0);
    struct stat identity;
    assert(fstat(pipes[1], &identity) == 0);
    struct pollfd ready = { .fd = pipes[0], .events = POLLIN };
    g_capture_fifo_fd = pipes[1];
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);

    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 235);
    struct stat different_fifo = identity;
    different_fifo.st_ino++;
    offer_settled_picture(&different_fifo, 1, now_ms() + 2500);
    assert(poll(&ready, 1, 350) == 1 && read_test_frame(pipes[0]) == 235);
    offer_settled_picture(&identity, 1, now_ms() - 1);
    assert(poll(&ready, 1, 350) == 1 && read_test_frame(pipes[0]) == 235
            && "a delayed grant must not acquire a new lifetime in the helper");

    offer_settled_picture(&identity, 1, now_ms() + 2500);
    assert(poll(&ready, 1, 550) == 0 && "accepted still should skip regular 200-ms replays");
    assert(read_test_frame(pipes[0]) == 235);
    apply_capture_controls((const unsigned char[]){0}, 1, 0);
    assert(poll(&ready, 1, 350) == 1 && read_test_frame(pipes[0]) == 235);

    offer_settled_picture(&identity, 1, now_ms() + 2500);
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    assert(poll(&ready, 1, 150) == 1 && read_test_frame(pipes[0]) == 16);
    assert(poll(&ready, 1, 175) == 1 && read_test_frame(pipes[0]) == 16);
    assert(poll(&ready, 1, 150) == 0 && "a grant alone has not established quiet output");
    assert(poll(&ready, 1, 350) == 1 && read_test_frame(pipes[0]) == 16);

    offer_settled_picture(&identity, 2, now_ms() + 2500);
    assert(poll(&ready, 1, 550) == 0);
    assert(read_test_frame(pipes[0]) == 16);
    offer_settled_picture(&identity, 2, now_ms() + 2500); /* a routine renewal preserves the observed quiet phase */
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 235);
    for (int i = 1; i <= 2; i++) {
        long long start = now_ms();
        assert(poll(&ready, 1, 175) == 1 && "a change after settled output needs two early successors");
        assert(read_test_frame(pipes[0]) == 235);
        long long elapsed = now_ms() - start;
        fprintf(stderr, "Settled FIFO: successor %d arrived after %lld ms\n", i, elapsed);
        assert(elapsed >= 70 && elapsed < 175);
    }
    assert(poll(&ready, 1, 150) == 0 && "two successors must not start a fast train");
    assert(read_test_frame(pipes[0]) == 235);

    offer_settled_picture(&identity, 3, now_ms() + 2500);
    assert(poll(&ready, 1, 550) == 0);
    assert(read_test_frame(pipes[0]) == 235);
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 16);
    assert(poll(&ready, 1, 175) == 1 && read_test_frame(pipes[0]) == 16);
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 235 && "new damage has priority over the second successor");
    assert(poll(&ready, 1, 175) == 1 && "settled burst retains its remaining successor for new damage");
    assert(read_test_frame(pipes[0]) == 235);
    assert(poll(&ready, 1, 150) == 0 && "new damage cannot refill the burst");
    assert(read_test_frame(pipes[0]) == 235);

    long long expires = now_ms() + 1200;
    offer_settled_picture(&identity, 5, expires);
    assert(poll(&ready, 1, 550) == 0);
    assert(read_test_frame(pipes[0]) == 235);
    while (now_ms() <= expires) usleep(1000);
    /* Finish the replay that becomes eligible when the lease expires.
       An empty poll before that write can race with the next grab. */
    assert(read_test_frame(pipes[0]) == 235);
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 16);
    assert(poll(&ready, 1, 175) == 1 && read_test_frame(pipes[0]) == 16);
    assert(poll(&ready, 1, 150) == 0 && "an expired lease cannot add a second early successor");
    assert(read_test_frame(pipes[0]) == 16);

    offer_settled_picture(&identity, 6, now_ms() + 2500);
    assert(poll(&ready, 1, 550) == 0);
    assert(read_test_frame(pipes[0]) == 16);
    apply_capture_controls((const unsigned char[]){0}, 1, 0);
    offer_settled_picture(&identity, 6, now_ms() + 2500);
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 235);
    assert(poll(&ready, 1, 175) == 1 && read_test_frame(pipes[0]) == 235);
    assert(poll(&ready, 1, 150) == 0 && "a regrant cannot inherit a revoked quiet phase");

    g_running = 0;
    notify_writer();
    pthread_join(writer, NULL);
    close(pipes[0]);
    close(pipes[1]);
    g_capture_fifo_fd = -1;
    apply_capture_controls((const unsigned char[]){0, fps, 245}, 3, 0);
}

static void fifo_advances_only_first_still_repeat_after_idle(void) {
    /* Exercise the capture helper's control pipe and the real frame FIFO. */
    const unsigned int fps = atomic_load(&g_fps);
    apply_capture_controls((const unsigned char[]){30, 244}, 2, 0);
    mode(8, 2, FOURCC('X','R','2','4'));
    int pipes[2];
    assert(pipe2(pipes, O_NONBLOCK | O_CLOEXEC) == 0);
    struct pollfd ready = { .fd = pipes[0], .events = POLLIN };
    g_capture_fifo_fd = pipes[1];
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);

    /* A first captured picture still uses the normal keepalive period. */
    grab_now();
    assert(read_test_frame(pipes[0]) == 37);
    assert(poll(&ready, 1, 150) == 0);
    assert(read_test_frame(pipes[0]) == 37);

    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 235);
    long long changed_at = now_ms();
    assert(read_test_frame(pipes[0]) == 235);
    long long first_repeat_ms = now_ms() - changed_at;
    fprintf(stderr, "FIFO: first still repeat after idle took %lld ms\n", first_repeat_ms);
    assert(first_repeat_ms >= 70 && first_repeat_ms < 175);
    assert(poll(&ready, 1, 150) == 0 && "the first repeat must not start a fast train");
    assert(read_test_frame(pipes[0]) == 235);

    /* An isolated change can get one early repeat. Equal 150-ms changes
       after that must release the new picture without another early repeat. */
    for (int i = 0; i < 5; i++) {
        bool white = i % 2 != 0;
        memset(g_framebuffer, white ? 255 : 0, (size_t)g_fb_size);
        grab_now();
        const unsigned char y = white ? 235 : 16;
        assert(read_test_frame(pipes[0]) == y);
        long long at = now_ms();
        if (i == 0) {
            assert(read_test_frame(pipes[0]) == y);
            assert(now_ms() - at < 140);
        }
        int until_next = (int)(at + 150 - now_ms());
        assert(until_next > 0);
        assert(poll(&ready, 1, until_next) == 0);
    }

    /* Turning off the profile after a qualified change cancels its early
       deadline and leaves the pending picture on the regular timer. */
    assert(read_test_frame(pipes[0]) == 16);
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 235);
    apply_capture_controls((const unsigned char[]){245}, 1, 0);
    assert(poll(&ready, 1, 150) == 0);
    assert(read_test_frame(pipes[0]) == 235);

    /* A new geometry publishes its first grab without a repeat from the old mode. */
    apply_capture_controls((const unsigned char[]){244}, 1, 0);
    mode(2, 8, FOURCC('X','R','2','4'));
    grab_now();
    assert(read_test_frame(pipes[0]) == 37);
    assert(poll(&ready, 1, 150) == 0);
    assert(read_test_frame(pipes[0]) == 37);

    g_running = 0;
    notify_writer();
    pthread_join(writer, NULL);
    close(pipes[0]);
    close(pipes[1]);
    g_capture_fifo_fd = -1;
    apply_capture_controls((const unsigned char[]){fps, 245}, 2, 0);
}

static void fifo_advances_two_still_repeats_after_idle(void) {
    const unsigned int fps = atomic_load(&g_fps);
    apply_capture_controls((const unsigned char[]){60, 246}, 2, 0);
    mode(8, 2, FOURCC('X','R','2','4'));
    grab_now();
    int pipes[2];
    assert(pipe2(pipes, O_NONBLOCK | O_CLOEXEC) == 0);
    struct pollfd ready = { .fd = pipes[0], .events = POLLIN };
    g_capture_fifo_fd = pipes[1];
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);
    assert(read_test_frame(pipes[0]) == 37);
    assert(poll(&ready, 1, 150) == 0);
    assert(read_test_frame(pipes[0]) == 37);

    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 235);
    const long long burst_start = now_ms();
    for (int i = 1; i <= 2; i++) {
        long long start = now_ms();
        assert(read_test_frame(pipes[0]) == 235);
        const long long elapsed = now_ms() - start;
        fprintf(stderr, "FIFO: still successor %d arrived after %lld ms\n", i, elapsed);
        assert(elapsed >= 20 && elapsed < 175);
    }
    const long long second_at = now_ms();
    assert(second_at - burst_start < 165 && "both VAAPI successors should arrive sooner than two 100ms waits");
    assert(poll(&ready, 1, 150) == 0 && "the third repeat uses the normal cadence");
    assert(read_test_frame(pipes[0]) == 235);
    const long long normal_gap = now_ms() - second_at;
    fprintf(stderr, "FIFO: third still successor used %lld ms\n", normal_gap);
    assert(normal_gap >= 175 && normal_gap < 300);

    /* A policy change discards the pending second repeat, even if the new
       policy is already back on when the writer wakes up. */
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 16);
    assert(read_test_frame(pipes[0]) == 16);
    apply_capture_controls((const unsigned char[]){245, 246}, 2, 0);
    assert(poll(&ready, 1, 150) == 0);
    assert(read_test_frame(pipes[0]) == 16);

    /* A rate-only read can arrive before the following policy command. */
    const unsigned char outside_rates[] = {61, 29};
    for (size_t i = 0; i < sizeof(outside_rates); i++) {
        memset(g_framebuffer, i == 0 ? 255 : 0, (size_t)g_fb_size);
        grab_now();
        const unsigned char y = i == 0 ? 235 : 16;
        assert(read_test_frame(pipes[0]) == y);
        assert(read_test_frame(pipes[0]) == y);
        apply_capture_controls(&outside_rates[i], 1, 0);
        assert(poll(&ready, 1, 150) == 0 && "an out-of-range rate retires the second repeat");
        assert(read_test_frame(pipes[0]) == y);
        apply_capture_controls((const unsigned char[]){60}, 1, 0);
    }

    /* A mode change retires the pending second repeat of the old geometry. */
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 235);
    assert(read_test_frame(pipes[0]) == 235);
    mode(2, 8, FOURCC('X','R','2','4'));
    grab_now();
    assert(read_test_frame(pipes[0]) == 37);
    assert(poll(&ready, 1, 150) == 0);
    assert(read_test_frame(pipes[0]) == 37);

    /* A second change within the first successor interval moves the
       outstanding burst to the newer picture. */
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 235);
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 16);
    const long long trailing_change = now_ms();
    assert(read_test_frame(pipes[0]) == 16);
    assert(read_test_frame(pipes[0]) == 16);
    const long long tail_successors_ms = now_ms() - trailing_change;
    fprintf(stderr, "FIFO: trailing change got both early successors in %lld ms\n", tail_successors_ms);
    assert(tail_successors_ms < 165);
    assert(poll(&ready, 1, 150) == 0);
    assert(read_test_frame(pipes[0]) == 16);

    /* Real damage carries over the one repeat still available. */
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 235);
    assert(read_test_frame(pipes[0]) == 235);
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 16);
    const long long partially_replaced_at = now_ms();
    assert(poll(&ready, 1, 150) == 1 && "partially sent burst retains its remaining successor");
    assert(read_test_frame(pipes[0]) == 16);
    fprintf(stderr, "FIFO: remaining successor reached the latest damage in %lld ms\n",
            now_ms() - partially_replaced_at);
    assert(poll(&ready, 1, 150) == 0 && "replacement damage cannot refill the burst");
    assert(read_test_frame(pipes[0]) == 16);

    g_running = 0;
    notify_writer();
    pthread_join(writer, NULL);
    close(pipes[0]);
    close(pipes[1]);
    g_capture_fifo_fd = -1;
    apply_capture_controls((const unsigned char[]){fps, 245}, 2, 0);
}

static void full_fifo_keeps_new_damage_ahead_of_early_repeat(unsigned char policy, int width, int height) {
    apply_capture_controls(&policy, 1, 0);
    mode(width, height, FOURCC('X','R','2','4'));
    grab_now();
    unsigned char frame[96 * 24 * 3 / 2];
    assert((size_t)g_packed_size == sizeof(frame));
    int pipes[2];
    assert(pipe2(pipes, O_NONBLOCK | O_CLOEXEC) == 0);
    assert(fcntl(pipes[1], F_SETPIPE_SZ, 1) >= (int)sizeof(frame));
    struct pollfd read_ready = { .fd = pipes[0], .events = POLLIN };
    struct pollfd write_ready = { .fd = pipes[1], .events = POLLOUT };
    g_capture_fifo_fd = pipes[1];
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);
    for (int i = 0; i < 2; i++) {
        assert(poll(&read_ready, 1, 1000) == 1);
        assert(read(pipes[0], frame, sizeof(frame)) == (ssize_t)sizeof(frame) && frame[0] == 37);
    }

    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(poll(&read_ready, 1, 1000) == 1);
    assert(poll(&write_ready, 1, 0) == 0);
    /* The old white frame still fills the pipe when the early repeat is due. */
    usleep(130000);
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    assert(read(pipes[0], frame, sizeof(frame)) == (ssize_t)sizeof(frame) && frame[0] == 235);
    assert(poll(&read_ready, 1, 1000) == 1);
    assert(read(pipes[0], frame, sizeof(frame)) == (ssize_t)sizeof(frame));
    assert(frame[0] == 16 && "an early repeat must not block real damage behind a full pipe");

    g_running = 0;
    notify_writer();
    pthread_join(writer, NULL);
    close(pipes[0]);
    close(pipes[1]);
    g_capture_fifo_fd = -1;
    apply_capture_controls((const unsigned char[]){245}, 1, 0);
}

static FILE *capture_metadata_stdout(int *saved_stdout) {
    int pipes[2];
    assert(pipe2(pipes, O_CLOEXEC) == 0);
    assert(fcntl(pipes[0], F_SETFL, O_NONBLOCK) == 0);
    assert(fflush(stdout) == 0);
    *saved_stdout = dup(STDOUT_FILENO);
    assert(*saved_stdout >= 0 && dup2(pipes[1], STDOUT_FILENO) == STDOUT_FILENO);
    close(pipes[1]);
    FILE *lines = fdopen(pipes[0], "r");
    assert(lines);
    return lines;
}

static void restore_metadata_stdout(FILE *lines, int saved_stdout) {
    assert(fflush(stdout) == 0);
    assert(dup2(saved_stdout, STDOUT_FILENO) == STDOUT_FILENO);
    close(saved_stdout);
    fclose(lines);
}

static size_t fill_stdout_pipe(void) {
    struct writer_stdout output = open_writer_stdout();
    assert(output.fd >= 0 && output.is_pipe);
    unsigned char filler[4096] = {0};
    size_t written = 0;
    ssize_t n;
    while ((n = write(output.fd, filler, sizeof(filler))) > 0)
        written += (size_t)n;
    assert(n < 0 && errno == EAGAIN && written > 0);
    assert(write(output.fd, filler, 1) < 0 && errno == EAGAIN);
    close(output.fd);
    return written;
}

static void drain_stdout_filler(FILE *lines, size_t remaining) {
    unsigned char filler[4096];
    while (remaining > 0) {
        size_t count = remaining < sizeof(filler) ? remaining : sizeof(filler);
        ssize_t n = read(fileno(lines), filler, count);
        assert(n > 0);
        remaining -= (size_t)n;
    }
}

static bool read_frame_metadata(FILE *lines, uintmax_t fields[4]) {
    char line[256];
    while (fgets(line, sizeof(line), lines)) {
        if (sscanf(line, "CAPTURE_RAW_FRAME %ju %ju %ju %ju", fields, fields + 1, fields + 2, fields + 3) == 4)
            return true;
    }
    clearerr(lines);
    return false;
}

static void expect_frame_metadata(FILE *lines, int fd, uint64_t ordinal, uint64_t revision) {
    struct stat identity;
    uintmax_t fields[4];
    assert(fstat(fd, &identity) == 0 && read_frame_metadata(lines, fields));
    assert(fields[0] == (uintmax_t)identity.st_dev && fields[1] == (uintmax_t)identity.st_ino);
    assert(fields[2] == ordinal && fields[3] == revision);
}

static void set_frame_metadata(bool enabled) {
    unsigned char command = enabled ? CAPTURE_METADATA_ENABLE : CAPTURE_METADATA_DISABLE;
    apply_capture_controls(&command, 1, 0);
}

static void fifo_reports_raw_frame_identity(void) {
    assert(!atomic_load(&g_capture_frame_metadata));
    const unsigned int fps = atomic_load(&g_fps);
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], path[PATH_MAX];
    int len = snprintf(dir, sizeof(dir), "%s/uscreen-raw-identity.XXXXXX", tmp ? tmp : "/tmp");
    assert(len > 0 && (size_t)len < sizeof(dir) && mkdtemp(dir));
    len = snprintf(path, sizeof(path), "%s/capture.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(path) && mkfifo(path, 0600) == 0);
    int replacement = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(replacement >= 0);

    int pipes[2];
    assert(pipe2(pipes, O_NONBLOCK | O_CLOEXEC) == 0);
    int saved_stdout;
    FILE *lines = capture_metadata_stdout(&saved_stdout);
    mode(8, 2, FOURCC('X','R','2','4'));
    g_fifo_path = path;
    g_capture_fifo_fd = pipes[1];
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);

    uintmax_t fields[4];
    grab_now();
    assert(read_test_frame(pipes[0]) == 37);
    assert(!read_frame_metadata(lines, fields));
    set_frame_metadata(true);
    assert(read_test_frame(pipes[0]) == 37);
    expect_frame_metadata(lines, pipes[0], 1, 1);

    /* Unchanged scanout keeps the revision of the first matching grab. */
    grab_now();
    assert(read_test_frame(pipes[0]) == 37);
    expect_frame_metadata(lines, pipes[0], 2, 1);

    memset(g_framebuffer, 0, (size_t)g_fb_size);
    g_framebuffer[g_off_r] = 255;
    grab_now();
    assert(read_test_frame(pipes[0]) == 63);
    expect_frame_metadata(lines, pipes[0], 3, 2);
    assert(read_test_frame(pipes[0]) == 63);
    expect_frame_metadata(lines, pipes[0], 4, 2);

    set_frame_metadata(false);
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    assert(read_test_frame(pipes[0]) == 235);
    assert(!read_frame_metadata(lines, fields));
    set_frame_metadata(true);
    assert(read_test_frame(pipes[0]) == 235);
    expect_frame_metadata(lines, pipes[0], 6, 3);
    assert(atomic_load(&g_fps) == fps);

    close(pipes[0]);
    assert(read_test_frame(replacement) == 235);
    expect_frame_metadata(lines, replacement, 0, 3);

    set_frame_metadata(false);
    g_running = 0;
    notify_writer();
    pthread_join(writer, NULL);
    close(g_capture_fifo_fd);
    g_capture_fifo_fd = -1;
    g_fifo_path = NULL;
    close(replacement);
    restore_metadata_stdout(lines, saved_stdout);
    assert(unlink(path) == 0 && rmdir(dir) == 0);
}

static void full_metadata_pipe_does_not_stall_frames(void) {
    int pipes[2];
    assert(pipe2(pipes, O_NONBLOCK | O_CLOEXEC) == 0);
    mode(4, 4, FOURCC('X','R','2','4'));
    grab_now();
    int saved_stdout;
    FILE *lines = capture_metadata_stdout(&saved_stdout);
    int stdout_flags = fcntl(STDOUT_FILENO, F_GETFL);
    assert(stdout_flags >= 0 && !(stdout_flags & O_NONBLOCK));
    size_t filler_bytes = fill_stdout_pipe();
    set_frame_metadata(true);
    g_capture_fifo_fd = pipes[1];
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);

    /* More than one second of complete frames also crosses a periodic
       progress line, which must not wait on the same full stdout pipe. */
    for (int i = 0; i < 7; i++)
        assert(read_test_frame(pipes[0]) == 37);
    assert(fcntl(STDOUT_FILENO, F_GETFL) == stdout_flags);
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    g_framebuffer[g_off_r] = 255;
    grab_now();
    assert(read_test_frame(pipes[0]) == 63);

    drain_stdout_filler(lines, filler_bytes);
    assert(read_test_frame(pipes[0]) == 63);
    expect_frame_metadata(lines, pipes[0], 8, 2);

    set_frame_metadata(false);
    g_running = 0;
    notify_writer();
    pthread_join(writer, NULL);
    close(pipes[0]);
    close(pipes[1]);
    g_capture_fifo_fd = -1;
    restore_metadata_stdout(lines, saved_stdout);
}

static void capture_waits_for_real_desktop_pixels(void) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], path[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s/uscreen-preview-first.XXXXXX", tmp ? tmp : "/tmp");
    assert(mkdtemp(dir));
    snprintf(base, sizeof(base), "%s/preview.fifo", dir);
    g_preview_fifo_path = base;

    for (int black = 1; black >= 0; black--) {
        /* Both modes contain 24 bytes of NV12, but have different geometry. */
        int width = black ? 8 : 4;
        int height = black ? 2 : 4;
        snprintf(path, sizeof(path), "%s.%dx%d", base, width, height);
        assert(mkfifo(path, 0600) == 0);
        int reader = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
        assert(reader >= 0);
        int primary[2];
        assert(pipe2(primary, O_NONBLOCK | O_CLOEXEC) == 0);
        mode(width, height, FOURCC('X','R','2','4'));
        assert(g_latest_valid && g_latest_grab_us == 0); /* initialized buffer */
        /* The capture loop can request its first update before a writer exists. */
        g_update_state = UPDATE_IDLE;
        update_ready_immediately = 1;
        empty_grab = 1;
        int requests = update_requests, attempted = grabs;
        long long due = g_last_request_ms + capture_request_period_ms();
        assert(capture_frame_if_ready(due));
        assert(update_requests == requests + 1 && grabs == attempted + 1);
        assert(!g_latest_grab_us);

        g_capture_fifo_fd = primary[1];
        g_running = 1;
        pthread_t writer, preview;
        assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);
        assert(pthread_create(&preview, NULL, preview_writer_thread, NULL) == 0);
        long long deadline = now_ms() + 1000;
        while (!atomic_load(&g_preview_reader) && now_ms() < deadline) usleep(1000);
        assert(atomic_load(&g_preview_reader));
        struct pollfd ready[] = {{.fd = reader, .events = POLLIN}, {.fd = primary[0], .events = POLLIN}};
        assert(poll(ready, 2, 60) == 0 && "neither stream may send the mode seed after an empty grab");
        empty_grab = 0;

        if (black) memset(g_framebuffer, 0, (size_t)g_fb_size);
        assert(capture_frame_if_ready(due + capture_request_period_ms()));
        assert(read_test_frame(reader) == (black ? 16 : 37));
        assert(read_test_frame(primary[0]) == (black ? 16 : 37));
        assert(g_latest_grab_us > 0);
        update_ready_immediately = 0;
        g_update_state = UPDATE_IDLE;

        g_running = 0;
        notify_writer();
        notify_event(g_preview_event);
        pthread_join(writer, NULL);
        pthread_join(preview, NULL);
        assert(g_preview_fifo_fd == -1);
        close(primary[0]);
        close(primary[1]);
        g_capture_fifo_fd = -1;
        close(reader);
        assert(unlink(path) == 0);
    }
    g_preview_fifo_path = NULL;
    g_running = 1;
    assert(rmdir(dir) == 0);
}

static void mode_change_does_not_wait_for_an_inflight_frame(void) {
    int pipes[2];
    assert(pipe2(pipes, O_NONBLOCK | O_CLOEXEC) == 0);
    const int width = 1920, height = 1200;
    mode(width, height, FOURCC('X','R','2','4'));
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    size_t old_size = (size_t)g_packed_size;
    int capacity = fcntl(pipes[0], F_GETPIPE_SZ);
    assert(capacity > 0 && (size_t)capacity < old_size);
    int saved_stdout;
    FILE *lines = capture_metadata_stdout(&saved_stdout);
    set_frame_metadata(true);
    g_capture_fifo_fd = pipes[1];
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);

    struct pollfd ready = { .fd = pipes[0], .events = POLLIN };
    assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
    expect_frame_metadata(lines, pipes[0], 0, 1); /* present before the first partial chunk can be read */
    /* The previous frame is still in flight. Leave the pipe full while
       replacing the capture buffers twice. */
    long long started = now_us();
    mode(8, 2, FOURCC('X','R','2','4'));
    mode(4, 4, FOURCC('X','R','2','4'));
    long long switch_us = now_us() - started;
    fprintf(stderr, "FIFO: two mode changes with an in-flight write took %lld us\n", switch_us);
    assert(switch_us < 120000 && "changing modes must not wait for a blocked writer");

    /* The writer finishes the old white frame and waits for the first grab
       in the latest mode before it can send another complete frame. */
    unsigned char bytes[65536];
    for (size_t offset = 0; offset < old_size;) {
        assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
        size_t count = old_size - offset;
        ssize_t n = read(pipes[0], bytes, count < sizeof(bytes) ? count : sizeof(bytes));
        assert(n > 0);
        for (ssize_t i = 0; i < n; i++, offset++)
            assert(bytes[i] == (offset < (size_t)width * height ? 235 : 128));
    }
    assert(poll(&ready, 1, 60) == 0);
    grab_now();
    assert(read_test_frame(pipes[0]) == 37);
    expect_frame_metadata(lines, pipes[0], 1, 2);
    set_frame_metadata(false);

    g_running = 0;
    pthread_mutex_lock(&g_swap_mutex);
    notify_writer();
    pthread_mutex_unlock(&g_swap_mutex);
    pthread_join(writer, NULL);
    close(pipes[0]);
    close(pipes[1]);
    g_capture_fifo_fd = -1;
    restore_metadata_stdout(lines, saved_stdout);
}

static void fifo_never_sends_a_new_geometry_to_the_old_reader(void) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], path[PATH_MAX], old_size[PATH_MAX], new_size[PATH_MAX], next[PATH_MAX];
    int len = snprintf(dir, sizeof(dir), "%s/uscreen-geometry.XXXXXX", tmp ? tmp : "/tmp");
    assert(len > 0 && (size_t)len < sizeof(dir) && mkdtemp(dir));
    len = snprintf(path, sizeof(path), "%s/capture.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(path) && mkfifo(path, 0600) == 0);
    len = snprintf(old_size, sizeof(old_size), "%s.4x4", path);
    assert(len > 0 && (size_t)len < sizeof(old_size) && link(path, old_size) == 0);
    len = snprintf(new_size, sizeof(new_size), "%s.8x2", path);
    assert(len > 0 && (size_t)len < sizeof(new_size));
    len = snprintf(next, sizeof(next), "%s.next", path);
    assert(len > 0 && (size_t)len < sizeof(next));
    int old_reader = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(old_reader >= 0);
    assert(mkfifo(new_size, 0600) == 0);
    int stale_reader = open(new_size, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(stale_reader >= 0);

    assert(setenv("USCREEN_SIZE_BOUND_FIFO", "1", 1) == 0);
    mode(2, 2, FOURCC('X','R','2','4'));
    mode(4, 4, FOURCC('X','R','2','4'));
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    g_fifo_path = path;
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);
    assert(read_test_frame(old_reader) == 235);

    /* 8x2 has the same byte count as 4x4, but a different row layout. Hold
       the previous encoder open while the host has yet to bind a new FIFO. */
    mode(8, 2, FOURCC('X','R','2','4'));
    struct pollfd old = { .fd = old_reader, .events = POLLIN };
    assert(poll(&old, 1, 120) == 0 && "old reader received a frame in the new geometry");
    unsigned char unexpected[24];
    ssize_t stale_bytes = read(stale_reader, unexpected, sizeof(unexpected));
    assert((stale_bytes == 0 || (stale_bytes < 0 && errno == EAGAIN)) &&
           "size link from an earlier host must not receive frames");
    assert(unlink(new_size) == 0);
    close(stale_reader);

    /* A rapid round trip can coalesce at the host. The original encoder
       can still receive correctly sized frames without seeing an EOF. */
    mode(4, 4, FOURCC('X','R','2','4'));
    grab_now();
    assert(read_test_frame(old_reader) == 37);
    mode(8, 2, FOURCC('X','R','2','4'));
    assert(mkfifo(next, 0600) == 0 && rename(next, path) == 0);
    assert(link(path, new_size) == 0);
    int new_reader = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    grab_now();
    assert(new_reader >= 0 && read_test_frame(new_reader) == 37);
    assert(read(old_reader, unexpected, sizeof(unexpected)) == 0);

    g_running = 0;
    pthread_mutex_lock(&g_swap_mutex);
    notify_writer();
    pthread_mutex_unlock(&g_swap_mutex);
    pthread_join(writer, NULL);
    close(g_capture_fifo_fd);
    close(old_reader);
    close(new_reader);
    g_capture_fifo_fd = -1;
    g_fifo_path = NULL;
    assert(unsetenv("USCREEN_SIZE_BOUND_FIFO") == 0);
    assert(unlink(new_size) == 0 && unlink(old_size) == 0 && unlink(path) == 0 && rmdir(dir) == 0);
}

static void fifo_uses_latest_frame_at_pacing_deadline(void) {
    int pipe_fds[2];
    assert(pipe2(pipe_fds, O_NONBLOCK | O_CLOEXEC) == 0);
    mode(4, 4, FOURCC('X','R','2','4'));
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    g_capture_fifo_fd = pipe_fds[1];
    g_fps = 5;
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);
    assert(read_test_frame(pipe_fds[0]) == 16);

    g_framebuffer[g_off_r] = 255;
    grab_now();  /* red, superseded before the next send is allowed */
    usleep(40000);
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    long long published = now_us();
    grab_now();
    unsigned char second = read_test_frame(pipe_fds[0]);
    if (second != 235)
        assert(read_test_frame(pipe_fds[0]) == 235);
    long long latest_us = now_us() - published;

    g_running = 0;
    pthread_mutex_lock(&g_swap_mutex);
    notify_writer();
    pthread_mutex_unlock(&g_swap_mutex);
    pthread_join(writer, NULL);
    close(pipe_fds[0]);
    close(pipe_fds[1]);
    g_capture_fifo_fd = -1;
    g_fps = 60;
    fprintf(stderr, "FIFO pacing: second luma %u, newest frame after %lld us\n", second, latest_us);
    assert(second == 235 && "the next slot must carry the newest published frame");
}

static bool read_white_nv12(int fd, int width, int height, unsigned char *first) {
    size_t luma = (size_t)width * height;
    size_t length = luma + luma / 2;
    size_t offset = 0;
    unsigned char bytes[8192];
    bool white = true;
    struct pollfd readable = { .fd = fd, .events = POLLIN };
    while (offset < length) {
        size_t left = length - offset;
        assert(poll(&readable, 1, 1000) == 1 && (readable.revents & POLLIN));
        ssize_t got = read(fd, bytes, left < sizeof(bytes) ? left : sizeof(bytes));
        assert(got > 0);
        if (offset == 0) *first = bytes[0];
        for (ssize_t i = 0; i < got; i++)
            white &= bytes[i] == (offset++ < luma ? 235 : 128);
    }
    return white;
}

static bool fifo_uses_latest_frame_when_first_byte_can_start(int width, int height, unsigned int fps) {
    int pipes[2];
    assert(pipe2(pipes, O_NONBLOCK | O_CLOEXEC) == 0);
    unsigned char filler[4096] = {0};
    int queued = 0;
    ssize_t wrote;
    while ((wrote = write(pipes[1], filler, sizeof(filler))) > 0)
        queued += (int)wrote;
    assert(queued > 0 && errno == EAGAIN);

    mode(width, height, FOURCC('X','R','2','4'));
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    g_framebuffer[g_off_r] = 255;
    grab_now();
    g_capture_fifo_fd = pipes[1];
    g_fps = fps;
    atomic_store(&observed_full_wait, false);
    atomic_store(&observed_fifo, pipes[1]);
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, writer_thread, NULL) == 0);
    long long deadline = now_ms() + 1000;
    while (!atomic_load(&observed_full_wait) && now_ms() < deadline) usleep(1000);
    assert(atomic_load(&observed_full_wait));

    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    long long published_us = now_us();
    int chunk = sizeof(filler);
    while (queued > 0) {
        if (queued < chunk) chunk = queued;
        ssize_t got = read(pipes[0], filler, (size_t)chunk);
        assert(got > 0);
        queued -= (int)got;
    }
    unsigned char first;
    bool newest_first = read_white_nv12(pipes[0], width, height, &first);
    unsigned char newest;
    if (!newest_first) assert(read_white_nv12(pipes[0], width, height, &newest));
    long long newest_latency_us = now_us() - published_us;
    fprintf(stderr, "Full FIFO before first byte: %dx%d@%u, first luma %u, complete newest frame after %lld us\n",
            width, height, fps, first, newest_latency_us);

    g_running = 0;
    notify_writer();
    pthread_join(writer, NULL);
    atomic_store(&observed_fifo, -1);
    if (g_capture_fifo_fd >= 0) close(g_capture_fifo_fd);
    close(pipes[0]);
    g_capture_fifo_fd = -1;
    g_fps = 60;
    return newest_first;
}

static int scale_preview_once(const unsigned char *src, int sw, int sh,
                              unsigned char *dst, int dw, int dh,
                              const unsigned char *dirty) {
    struct preview_area_workspace *workspace = NULL;
    int ok = preview_scale_nv12(src, sw, sh, dst, dw, dh, dirty, &workspace);
    free(workspace);
    return ok;
}

static void preview_area_reference(const unsigned char *src, int sw, int sh,
                                   unsigned char *dst, int dw, int dh, int step,
                                   unsigned int *sums, const unsigned char *dirty) {
    struct preview_span columns[PREVIEW_MAX_W];
    preview_columns(columns, sw, dw);
    preview_area_plane(src, sw, sh, dst, dw, dh, step, sums, dirty, columns);
}

static void preview_half_scale_averages_luma_and_separate_chroma() {
    const unsigned char source[] = {
        0, 1, 2, 3, 4, 5, 6, 7,
        8, 9, 10, 11, 12, 13, 14, 15,
        10, 20, 30, 40, 50, 60, 70, 80,
    };
    const unsigned char expected[] = {3, 5, 11, 13, 40, 50};
    unsigned char actual[sizeof(expected)] = {0};
    assert(scale_preview_once(source, 4, 4, actual, 2, 2, NULL));
    assert(memcmp(expected, actual, sizeof(expected)) == 0);
}

static void preview_fractional_scale_keeps_thin_strokes_and_chroma() {
    unsigned char source[6 * 6 * 3 / 2];
    unsigned char expected[4 * 4 * 3 / 2], actual[sizeof(expected)];
    memset(source, 16, 36);
    memset(source + 36, 128, sizeof(source) - 36);
    memset(expected, 16, 16);
    memset(expected + 16, 128, sizeof(expected) - 16);
    // Neither pixel falls on the former 6-to-4 nearest-neighbour grid.
    source[2 * 6 + 2] = 235;
    source[5 * 6 + 5] = 235;
    expected[1 * 4 + 1] = 113;
    expected[3 * 4 + 3] = 113;
    source[36 + 2 * 6 + 4] = 218;
    source[36 + 2 * 6 + 5] = 38;
    expected[16 + 4 + 2] = 168;
    expected[16 + 4 + 3] = 88;
    assert(scale_preview_once(source, 6, 6, actual, 4, 4, NULL));
    assert(memcmp(expected, actual, sizeof(expected)) == 0);
}

static void fractional_preview_keeps_correct_coverage_across_modes(void) {
    struct preview_area_workspace *workspace = NULL;
    const int sizes[][4] = {{6, 6, 4, 4}, {6, 8, 4, 6}, {10, 8, 6, 4}, {10, 8, 8, 4}};
    unsigned char source[10 * 8 * 3 / 2], expected[8 * 6 * 3 / 2], actual[sizeof(expected)];
    for (size_t i = 0; i < sizeof(source); i++)
        source[i] = (i * 13 + i / 5) % 256;

    for (size_t i = 0; i < sizeof(sizes) / sizeof(sizes[0]); i++) {
        int sw = sizes[i][0], sh = sizes[i][1], dw = sizes[i][2], dh = sizes[i][3];
        const unsigned char dirty = 0x02;
        const unsigned char *masks[] = { NULL, &dirty };
        for (size_t mask = 0; mask < sizeof(masks) / sizeof(masks[0]); mask++) {
            memset(expected, 0x61, sizeof(expected));
            memset(actual, 0x61, sizeof(actual));
            assert(scale_preview_once(source, sw, sh, expected, dw, dh, masks[mask]));
            assert(preview_scale_nv12(source, sw, sh, actual, dw, dh, masks[mask], &workspace));
            assert(memcmp(expected, actual, sizeof(expected)) == 0);
        }
    }
    free(workspace);
}

static void check_preview_integer_scale(int factor) {
    enum { dw = 8, dh = 6 };
    const int sw = dw * factor, sh = dh * factor;
    unsigned char source[sw * sh * 3 / 2];
    unsigned char expected[dw * dh * 3 / 2], actual[sizeof(expected)];
    unsigned int row_sums[sw];
    const unsigned char dirty = 0x05;
    const unsigned char *masks[] = {NULL, &dirty};
    for (size_t i = 0; i < sizeof(source); i++)
        source[i] = (i * 13 + i / 7) % 256;
    for (size_t i = 0; i < sizeof(masks) / sizeof(*masks); i++) {
        memset(expected, 0x61, sizeof(expected));
        memset(actual, 0x61, sizeof(actual));
        preview_area_reference(source, sw, sh, expected, dw, dh, 1, row_sums, masks[i]);
        preview_area_reference(source + sw * sh, sw / 2, sh / 2,
                           expected + dw * dh, dw / 2, dh / 2, 2, row_sums, masks[i]);
        assert(scale_preview_once(source, sw, sh, actual, dw, dh, masks[i]));
        assert(memcmp(expected, actual, sizeof(expected)) == 0);
    }
}

static void check_preview_three_phase_filter(int size) {
    unsigned char source[16 * 16 * 3 / 2];
    unsigned char expected[6 * 6 * 3 / 2], actual[sizeof(expected)];
    unsigned int row_sums[16];
    const unsigned char dirty = 0x02;
    const unsigned char *damage[] = {NULL, &dirty};
    for (size_t i = 0; i < sizeof(source); i++)
        source[i] = (i * 71 + i / 3) % 256;
    for (size_t i = 0; i < sizeof(damage) / sizeof(*damage); i++) {
        memset(expected, 0x61, sizeof(expected));
        memset(actual, 0x61, sizeof(actual));
        preview_area_reference(source, size, size, expected, 6, 6, 1, row_sums, damage[i]);
        preview_area_reference(source + size * size, size / 2, size / 2,
                           expected + 36, 3, 3, 2, row_sums, damage[i]);
        assert(scale_preview_once(source, size, size, actual, 6, 6, damage[i]));
        assert(memcmp(expected, actual, sizeof(expected)) == 0);
    }
}

static void blocked_preview_never_stalls_main_fifo(void) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], path[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s/uscreen-preview.XXXXXX", tmp ? tmp : "/tmp");
    assert(mkdtemp(dir));
    snprintf(base, sizeof(base), "%s/preview.fifo", dir);
    snprintf(path, sizeof(path), "%s.4x4", base);
    assert(mkfifo(path, 0600) == 0);
    int blocked = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(blocked >= 0);
    int filler = open(path, O_WRONLY | O_NONBLOCK | O_CLOEXEC);
    assert(filler >= 0);
    unsigned char junk[4096] = {0};
    while (write(filler, junk, sizeof(junk)) > 0) {}
    assert(errno == EAGAIN);
    close(filler);

    int main_pipe[2];
    assert(pipe2(main_pipe, O_NONBLOCK | O_CLOEXEC) == 0);
    mode(4, 4, FOURCC('X','R','2','4'));
    black_frame();
    g_preview_fifo_path = base;
    g_capture_fifo_fd = main_pipe[1];
    g_running = 1;
    pthread_t preview, main_writer;
    assert(pthread_create(&preview, NULL, preview_writer_thread, NULL) == 0);
    assert(pthread_create(&main_writer, NULL, writer_thread, NULL) == 0);
    long long deadline = now_ms() + 1000;
    while (!atomic_load(&g_preview_reader) && now_ms() < deadline) usleep(1000);
    assert(atomic_load(&g_preview_reader));
    g_framebuffer[g_off_r] = 255;
    grab_now();
    int saw_red = 0;
    deadline = now_ms() + 1000;
    while (!saw_red && now_ms() < deadline) {
        unsigned char value = read_test_frame(main_pipe[0]);
        saw_red = value == 63;
    }
    assert(saw_red && "normal video must keep delivering with a blocked preview reader");
    deadline = now_ms() + 1000;
    while (!atomic_load(&g_preview_stalls) && now_ms() < deadline) usleep(1000);
    assert(atomic_load(&g_preview_stalls) > 0);

    g_running = 0;
    pthread_mutex_lock(&g_swap_mutex);
    notify_writer();
    pthread_mutex_unlock(&g_swap_mutex);
    notify_event(g_preview_event);
    pthread_join(preview, NULL);
    pthread_join(main_writer, NULL);
    close(main_pipe[0]); close(main_pipe[1]); close(blocked);
    g_capture_fifo_fd = -1;
    g_preview_fifo_path = NULL;
    unlink(path); rmdir(dir);
    fprintf(stderr, "Preview: blocked reader retired %u times; main FIFO delivered red\n",
            atomic_load(&g_preview_stalls));
}

static void preview_reader_ignores_unrelated_opens(void) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], path[PATH_MAX], other[PATH_MAX];
    int n = snprintf(dir, sizeof(dir), "%s/uscreen-preview-events.XXXXXX", tmp ? tmp : "/tmp");
    assert(n > 0 && (size_t)n < sizeof(dir) && mkdtemp(dir));
    n = snprintf(base, sizeof(base), "%s/preview.fifo", dir);
    assert(n > 0 && (size_t)n < sizeof(base));
    n = snprintf(path, sizeof(path), "%s.4x4", base);
    assert(n > 0 && (size_t)n < sizeof(path) && mkfifo(path, 0600) == 0);
    n = snprintf(other, sizeof(other), "%s/other", dir);
    assert(n > 0 && (size_t)n < sizeof(other));
    int file = open(other, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    assert(file >= 0 && close(file) == 0);

    mode(4, 4, FOURCC('X','R','2','4'));
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    assert(g_latest_valid);
    eventfd_t wake;
    assert(eventfd_read(g_preview_event, &wake) == 0 || errno == EAGAIN);
    atomic_store(&preview_reader_waits, 0);
    g_preview_fifo_path = base;
    g_running = 1;
    pthread_t preview;
    assert(pthread_create(&preview, NULL, preview_writer_thread, NULL) == 0);
    long long deadline = now_ms() + 1000;
    while (atomic_load(&preview_reader_waits) == 0 && now_ms() < deadline) usleep(1000);
    assert(atomic_load(&preview_reader_waits) == 1 && "preview must be waiting for a reader");

    for (unsigned int i = 0; i < 40; i++) {
        file = open(other, O_RDONLY | O_CLOEXEC);
        assert(file >= 0 && close(file) == 0);
        usleep(3000);
    }
    unsigned int extra_waits = atomic_load(&preview_reader_waits) - 1;
    fprintf(stderr, "Parked preview: %u additional waits for 40 unrelated opens\n", extra_waits);
    assert(extra_waits == 0 && "unrelated opens must not wake the parked preview");

    int reader = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(reader >= 0 && read_test_frame(reader) == 16);
    g_running = 0;
    notify_event(g_preview_event);
    assert(pthread_join(preview, NULL) == 0);
    close(reader);
    g_preview_fifo_path = NULL;
    assert(unlink(other) == 0 && unlink(path) == 0 && rmdir(dir) == 0);
}

static void preview_only_reader_gets_static_frame(void) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], path[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s/uscreen-preview-static.XXXXXX", tmp ? tmp : "/tmp");
    assert(mkdtemp(dir));
    snprintf(base, sizeof(base), "%s/preview.fifo", dir);
    snprintf(path, sizeof(path), "%s.4x4", base);
    int foreign = open(path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    assert(foreign >= 0 && close(foreign) == 0);
    int opened = inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
    assert(opened >= 0 && inotify_add_watch(opened, path, IN_OPEN) >= 0);
    mode(4, 4, FOURCC('X','R','2','4'));
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    assert(g_latest_valid);
    eventfd_t wake;
    assert(eventfd_read(g_preview_event, &wake) == 0 || errno == EAGAIN);
    atomic_store(&preview_reader_waits, 0);
    g_preview_fifo_path = base;
    g_running = 1;
    pthread_t preview;
    assert(pthread_create(&preview, NULL, preview_writer_thread, NULL) == 0);
    long long deadline = now_ms() + 1000;
    while (atomic_load(&preview_reader_waits) == 0 && now_ms() < deadline) usleep(1000);
    assert(atomic_load(&preview_reader_waits) == 1 && "preview must be waiting for a reader");
    usleep(700000);
    /* Check the quiet interval before replacing the path, which correctly
       generates inotify events of its own. */
    assert(atomic_load(&preview_reader_waits) == 1 && "a readerless preview must not poll for a new FIFO");
    struct pollfd foreign_open = { .fd = opened, .events = POLLIN };
    assert(poll(&foreign_open, 1, 0) == 0 && "preview writer must never open a foreign file");
    assert(close(opened) == 0 && unlink(path) == 0);
    assert(mkfifo(path, 0600) == 0);
    int reader = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(reader >= 0);
    deadline = now_ms() + 1000;
    while (!atomic_load(&g_preview_reader) && now_ms() < deadline) usleep(1000);
    assert(atomic_load(&g_preview_reader));
    assert(read_test_frame(reader) == 16);
    assert(read_test_frame(reader) == 16); /* idle keepalive, no main reader */
    /* Force the final change inside the preview pacing interval. It must
       still arrive once the interval opens, even without further damage. */
    atomic_store(&g_preview_last_ms, now_ms());
    g_framebuffer[g_off_r] = 255;
    grab_now();
    int red = 0;
    for (int frame = 0; frame < 5 && !red; frame++) {
        red = read_test_frame(reader) == 63;
    }
    assert(red && "the final change must survive preview pacing");
    close(reader);
    deadline = now_ms() + 1000;
    while (atomic_load(&g_preview_reader) && now_ms() < deadline) usleep(1000);
    assert(!atomic_load(&g_preview_reader) && "the idle writer must notice reader departure");
    assert(unlink(path) == 0 && mkfifo(path, 0600) == 0);
    reader = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(reader >= 0);
    assert(read_test_frame(reader) == 63 && "reopened preview must replay the current image");

    g_running = 0;
    notify_event(g_preview_event);
    pthread_join(preview, NULL);
    close(reader);
    g_preview_fifo_fd = -1;
    g_preview_fifo_path = NULL;
    unlink(path); rmdir(dir);
    fputs("Preview: event-only startup and first current image after reopen\n", stderr);
}

static unsigned char read_preview_tag(int fd) {
    struct pollfd ready = { .fd = fd, .events = POLLIN };
    assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN)
           && "tagged preview reader did not receive a record");
    unsigned char tag;
    assert(read(fd, &tag, 1) == 1);
    return tag;
}

static void check_quantized_preview_pixels(int fd, size_t changed_at, unsigned char changed) {
    const size_t luma = 960 * 600, length = luma + luma / 2;
    for (size_t offset = 0; offset < length;) {
        struct pollfd ready = { .fd = fd, .events = POLLIN };
        assert(poll(&ready, 1, 1000) == 1 && (ready.revents & POLLIN));
        unsigned char bytes[4096];
        size_t left = length - offset;
        ssize_t got = read(fd, bytes, left < sizeof(bytes) ? left : sizeof(bytes));
        assert(got > 0);
        for (ssize_t i = 0; i < got; i++, offset++)
            assert(bytes[i] == (offset == changed_at ? changed : offset < luma ? 16 : 128));
    }
}

static void preview_repeats_quantization_equivalent_scale(int width, int height, int quiet_row,
                                                         unsigned char visible_gray, bool disjoint_bands) {
    bool scaled_preview = width != 960 || height != 600;
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], path[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s/uscreen-preview-quantized.XXXXXX", tmp ? tmp : "/tmp");
    assert(mkdtemp(dir));
    snprintf(base, sizeof(base), "%s/preview.fifo", dir);
    snprintf(path, sizeof(path), "%s.960x600.repeat-v1", base);
    assert(mkfifo(path, 0600) == 0);
    int reader = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(reader >= 0);

    g_preview_fifo_path = base;
    mode(width, height, FOURCC('X','R','2','4'));
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    unsigned char *quiet_pixel = g_framebuffer + (size_t)quiet_row * g_mode_stride;
    grab_now();
    /* Warm both rotating conversion buffers before the preview attaches.
       The first post-mode fill can still owe every row of the old seed. */
    quiet_pixel[g_off_b] = 1;
    quiet_pixel[g_off_g] = quiet_pixel[g_off_r] = scaled_preview;
    grab_now();
    quiet_pixel[g_off_b] = quiet_pixel[g_off_g] = quiet_pixel[g_off_r] = 0;
    grab_now();
    g_running = 1;
    pthread_t writer;
    long long preview_ms = now_ms();
    atomic_store(&preview_fixture_now_ms, preview_ms);
    assert(pthread_create(&writer, NULL, preview_writer_with_fixture_clock, NULL) == 0);
    assert(read_preview_tag(reader) == 0);
    check_quantized_preview_pixels(reader, 0, 16);
    assert(atomic_load(&g_preview_last_ms) == preview_ms);

    /* A delta of one blue level rounds back to black in RGB-to-NV12.
       For scaled previews, use gray so it survives conversion and rounds
       away in the scaler. A fractional box spans both output row pairs. */
    quiet_pixel[g_off_b] = 1;
    quiet_pixel[g_off_g] = quiet_pixel[g_off_r] = scaled_preview;
    const int extra_rows[] = {32, 96, 512};
    if (disjoint_bands) {
        for (size_t i = 0; i < sizeof(extra_rows) / sizeof(extra_rows[0]); i++) {
            unsigned char *pixel = g_framebuffer + (size_t)extra_rows[i] * g_mode_stride;
            pixel[g_off_b] = 1;
            pixel[g_off_g] = pixel[g_off_r] = scaled_preview;
        }
    }
    grab_now();
    unsigned char quiet_luma = scaled_preview ? 17 : 16;
    assert(g_latest_valid && g_latest[(size_t)quiet_row * g_out_w] == quiet_luma);
    pthread_mutex_lock(&g_swap_mutex);
    assert(g_preview_dirty_rows);
    if (!disjoint_bands) {
        for (int i = 0; i < g_dirty_bytes; i++)
            assert(g_preview_dirty_rows[i] == (i == quiet_row / 16 ? 1u << (quiet_row / 2 % 8) : 0));
    }
    unsigned char scaled[(600 / 2 + 7) / 8] = {0};
    assert(preview_scaled_dirty_rows(scaled, g_preview_dirty_rows, height, 600));
    unsigned char expected[sizeof(scaled)] = {quiet_row ? 3 : 1};
    if (disjoint_bands) {
        for (size_t i = 0; i < sizeof(extra_rows) / sizeof(extra_rows[0]); i++) {
            int pair = extra_rows[i] / (scaled_preview ? 4 : 2);
            expected[pair / 8] |= 1u << (pair % 8);
        }
    }
    assert(memcmp(scaled, expected, sizeof(scaled)) == 0);
    pthread_mutex_unlock(&g_swap_mutex);
    assert(PREVIEW_PERIOD_MS < IDLE_KEEPALIVE_MS);
    preview_ms += PREVIEW_PERIOD_MS;
    atomic_store(&preview_fixture_now_ms, preview_ms);
    notify_event(g_preview_event);
    assert(read_preview_tag(reader) == 1 && "quantization-equivalent preview must use one byte");
    assert(atomic_load(&g_preview_last_ms) == preview_ms);

    /* A brighter change survives the same filter. In the fractional cases
       the first output pair stays black and only the second becomes visible. */
    quiet_pixel[g_off_b] = quiet_pixel[g_off_g] = quiet_pixel[g_off_r] = 0;
    if (disjoint_bands) {
        for (size_t i = 0; i < sizeof(extra_rows) / sizeof(extra_rows[0]); i++) {
            unsigned char *pixel = g_framebuffer + (size_t)extra_rows[i] * g_mode_stride;
            pixel[g_off_b] = pixel[g_off_g] = pixel[g_off_r] = 0;
        }
    }
    int visible_row = quiet_row ? quiet_row + 1 : 0;
    unsigned char *visible_pixel = g_framebuffer + (size_t)visible_row * g_mode_stride;
    visible_pixel[g_off_b] = visible_pixel[g_off_g] = visible_pixel[g_off_r] = visible_gray;
    preview_ms += disjoint_bands ? PREVIEW_PERIOD_MS : 1;
    atomic_store(&preview_fixture_now_ms, preview_ms);
    grab_now();
    assert(g_latest_valid && g_latest[(size_t)visible_row * g_out_w] > quiet_luma);
    notify_event(g_preview_event);
    assert(read_preview_tag(reader) == 0 && "visible change must emit a full record");
    check_quantized_preview_pixels(reader, quiet_row ? 2 * 960 : 0, 17);
    assert(atomic_load(&g_preview_last_ms) == preview_ms);

    g_running = 0;
    notify_event(g_preview_event);
    pthread_join(writer, NULL);
    assert(close(reader) == 0);
    g_preview_fifo_path = NULL;
    assert(unlink(path) == 0 && rmdir(dir) == 0);
    printf("PASS: %dx%d %squantized change repeats, visible change retains exact NV12\n",
           width, height, disjoint_bands ? "disjoint " : "");
}

static void preview_repeats_quantization_equivalent_scales(void) {
    preview_repeats_quantization_equivalent_scale(960, 600, 0, 1, false);
    preview_repeats_quantization_equivalent_scale(1920, 1200, 0, 3, false);
    preview_repeats_quantization_equivalent_scale(2560, 1600, 4, 12, false);
    preview_repeats_quantization_equivalent_scale(2960, 1848, 6, 8, false);
    preview_repeats_quantization_equivalent_scale(1920, 1200, 0, 3, true);
    preview_repeats_quantization_equivalent_scale(960, 600, 0, 1, true);
}

static void preview_equivalent_followup_stays_pending(int width, int height) {
    bool scaled_preview = width > PREVIEW_MAX_W;
    g_preview_fifo_path = "preview-fixture";
    mode(width, height, FOURCC('X','R','2','4'));
    atomic_store(&g_preview_reader, 1);
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    g_framebuffer[g_off_b] = 1;
    g_framebuffer[g_off_r] = g_framebuffer[g_off_g] = scaled_preview;
    grab_now();
    g_framebuffer[g_off_b] = g_framebuffer[g_off_r] = g_framebuffer[g_off_g] = 0;
    grab_now();

    long long stamp = now_ms();
    use_preview_fixture_clock = true;
    atomic_store(&preview_fixture_now_ms, stamp);
    atomic_store(&g_preview_last_ms, 0);
    struct preview_snapshot sample = {0};
    unsigned int generation = atomic_load(&g_preview_generation);
    size_t size = 0;
    long long retry = -1;
    unsigned char *previous = preview_sample_latest(generation, &sample, &size, &retry, NULL, 0);
    int dw, dh;
    preview_dimensions(width, height, &dw, &dh);
    assert(previous && size == (size_t)dw * dh * 3 / 2);
    sample.check_equal_output = true;

    g_framebuffer[g_off_b] = 1;
    g_framebuffer[g_off_r] = g_framebuffer[g_off_g] = scaled_preview;
    grab_now();
    stamp += PREVIEW_PERIOD_MS;
    atomic_store(&preview_fixture_now_ms, stamp);
    assert(preview_sample_latest(generation, &sample, &size, &retry, previous, size) == previous);
    assert(sample.equal_output);
    if (scaled_preview) assert(sample.data && sample.data[0] == 17);

    g_framebuffer[g_off_b] = g_framebuffer[g_off_r] = g_framebuffer[g_off_g] = 0;
    grab_now();
    atomic_store(&preview_fixture_now_ms, stamp + 1);
    assert(preview_sample_latest(generation, &sample, &size, &retry, previous, size) == NULL);
    assert(retry == stamp + PREVIEW_PERIOD_MS && atomic_load(&g_preview_last_ms) == stamp);
    assert(atomic_load(&g_preview_dirty) && g_preview_dirty_rows[0] == 1);
    if (scaled_preview) assert(sample.data && sample.data[0] == 16);
    atomic_store(&preview_fixture_now_ms, retry);
    assert(preview_sample_latest(generation, &sample, &size, &retry, previous, size) == previous);
    assert(sample.equal_output && !atomic_load(&g_preview_dirty));

    free(previous);
    clear_preview_snapshot(&sample);
    use_preview_fixture_clock = false;
    atomic_store(&g_preview_reader, 0);
    g_preview_fifo_path = NULL;
    printf("PASS: %dx%d early equivalent change preserves the preview deadline and dirty rows\n", width, height);
}

static void preview_repeat_fifo_protocol(void) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], raw[PATH_MAX], tagged[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s/uscreen-preview-repeat.XXXXXX", tmp ? tmp : "/tmp");
    assert(mkdtemp(dir));
    snprintf(base, sizeof(base), "%s/preview.fifo", dir);
    snprintf(raw, sizeof(raw), "%s.4x4", base);
    snprintf(tagged, sizeof(tagged), "%s.4x4.repeat-v1", base);
    assert(mkfifo(raw, 0600) == 0 && mkfifo(tagged, 0600) == 0);

    int raw_reader = open(raw, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    int tagged_reader = open(tagged, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(raw_reader >= 0 && tagged_reader >= 0);
    g_preview_fifo_path = base;
    mode(4, 4, FOURCC('X','R','2','4'));
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, preview_writer_thread, NULL) == 0);

    assert(read_preview_tag(tagged_reader) == 0 && read_test_frame(tagged_reader) == 235);
    assert(read_preview_tag(tagged_reader) == 1);
    assert(read_preview_tag(tagged_reader) == 1 && "a repeat has no NV12 payload");
    unsigned char never;
    assert(read(raw_reader, &never, 1) == 0 && "tagged reader must take precedence at open");

    unsigned int generation = atomic_load(&g_preview_generation);
    mode(5, 4, FOURCC('X','R','2','4')); /* A new source mode still fits the 4x4 FIFO. */
    assert(atomic_load(&g_preview_generation) != generation && g_preview_w == 4 && g_preview_h == 4);
    memset(g_framebuffer, 0, (size_t)g_fb_size);
    grab_now();
    unsigned char tag = read_preview_tag(tagged_reader);
    long long deadline = now_ms() + 1000;
    while (tag == 1 && now_ms() < deadline) tag = read_preview_tag(tagged_reader);
    assert(tag == 0 && read_test_frame(tagged_reader) == 16);
    assert(read_preview_tag(tagged_reader) == 1);

    assert(close(tagged_reader) == 0);
    assert(read_test_frame(raw_reader) == 16);
    assert(read_test_frame(raw_reader) == 16 && "the legacy FIFO keeps its full NV12 idle repeat");
    assert(unlink(tagged) == 0 && mkfifo(tagged, 0600) == 0);
    tagged_reader = open(tagged, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(tagged_reader >= 0);
    assert(read_test_frame(raw_reader) == 16 && "an open legacy descriptor must never switch formats");
    assert(close(raw_reader) == 0);
    assert(read_preview_tag(tagged_reader) == 0 && read_test_frame(tagged_reader) == 16);
    assert(read_preview_tag(tagged_reader) == 1);

    assert(close(tagged_reader) == 0);
    deadline = now_ms() + 1000;
    while (atomic_load(&g_preview_reader) && now_ms() < deadline) usleep(1000);
    assert(!atomic_load(&g_preview_reader));
    assert(unlink(tagged) == 0 && link(raw, tagged) == 0);
    raw_reader = open(raw, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(raw_reader >= 0);
    assert(read_test_frame(raw_reader) == 16 && "a tagged pathname cannot alias a raw FIFO");

    g_running = 0;
    notify_event(g_preview_event);
    pthread_join(writer, NULL);
    assert(close(raw_reader) == 0);
    g_preview_fifo_path = NULL;
    assert(unlink(tagged) == 0 && unlink(raw) == 0 && rmdir(dir) == 0);
    puts("PASS: tagged preview emits one-byte stills and full pictures on FIFO and mode changes");
}

static void run_preview_late_writer_deadline_case(bool drain_after_expiry) {
    const int width = 960, height = 600;
    const size_t frame_size = (size_t)width * height * 3 / 2;
    const size_t record_size = frame_size + 1;
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], raw[PATH_MAX], tagged[PATH_MAX];
    int len = snprintf(dir, sizeof(dir), "%s/uscreen-preview-late.XXXXXX", tmp ? tmp : "/tmp");
    assert(len > 0 && (size_t)len < sizeof(dir) && mkdtemp(dir));
    len = snprintf(base, sizeof(base), "%s/preview.fifo", dir);
    assert(len > 0 && (size_t)len < sizeof(base));
    len = snprintf(raw, sizeof(raw), "%s.%dx%d", base, width, height);
    assert(len > 0 && (size_t)len < sizeof(raw));
    len = snprintf(tagged, sizeof(tagged), "%s.repeat-v1", raw);
    assert(len > 0 && (size_t)len < sizeof(tagged));
    assert(mkfifo(raw, 0600) == 0 && mkfifo(tagged, 0600) == 0);

    int reader = open(tagged, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(reader >= 0 && fcntl(reader, F_SETPIPE_SZ, 4096) > 0);
    struct stat identity;
    assert(fstat(reader, &identity) == 0);
    assert(g_preview_fifo_fd < 0);
    mode(width, height, FOURCC('X','R','2','4'));
    if (g_latest_valid) consume();
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    unsigned char expected_y = 235;
    if (!g_latest_valid) {
        memset(g_framebuffer, 0, (size_t)g_fb_size);
        grab_now();
        expected_y = 16;
    }
    assert(g_latest_valid);

    preview_deadline_fixture_bytes = malloc(record_size);
    assert(preview_deadline_fixture_bytes);
    memset(preview_deadline_fixture_bytes, 0, record_size);
    preview_deadline_fixture_reader = reader;
    preview_deadline_fixture_capacity = record_size;
    atomic_store(&preview_deadline_fixture_now_ms, 10000);
    atomic_store(&preview_deadline_fixture_writes, 0);
    atomic_store(&preview_initial_polls, 0);
    atomic_store(&preview_deadline_fixture_expired_attempts, 0);
    atomic_store(&preview_deadline_fixture_first_write, 0);
    atomic_store(&preview_deadline_fixture_captured, 0);
    atomic_store(&preview_deadline_fixture_drain, drain_after_expiry);
    atomic_store(&preview_deadline_fixture_rebase, false);
    atomic_store(&preview_deadline_fixture_expired, false);
    atomic_store(&preview_deadline_fixture_expiry_fired, false);
    atomic_store(&g_preview_last_ms, 0);
    long long stalls_before = atomic_load(&g_preview_stalls);
    g_preview_fifo_path = base;
    g_running = 1;

    pthread_t writer;
    assert(pthread_create(&writer, NULL, preview_writer_with_deadline_fixture_clock, NULL) == 0);
    long long wait_until = now_ms() + 3000;
    if (drain_after_expiry) {
        while (atomic_load(&preview_deadline_fixture_expired_attempts) == 0
                && atomic_load(&g_preview_stalls) == stalls_before && now_ms() < wait_until)
            usleep(1000);
        long long captured = atomic_load(&preview_deadline_fixture_captured);
        while ((size_t)captured < record_size && atomic_load(&g_preview_stalls) == stalls_before
                && now_ms() < wait_until) {
            struct pollfd ready = { .fd = reader, .events = POLLIN };
            if (poll(&ready, 1, 10) != 1 || !(ready.revents & POLLIN)) continue;
            ssize_t n = read(reader, preview_deadline_fixture_bytes + (size_t)captured,
                    record_size - (size_t)captured);
            if (n > 0) captured += n;
        }
        atomic_store(&preview_deadline_fixture_captured, captured);
    } else {
        while (atomic_load(&g_preview_stalls) == stalls_before && now_ms() < wait_until)
            usleep(1000);
    }

    if (drain_after_expiry) {
        assert((size_t)atomic_load(&preview_deadline_fixture_captured) == record_size);
        assert(atomic_load(&g_preview_stalls) == stalls_before);
        assert(atomic_load(&preview_deadline_fixture_expired_attempts) > 0);
        assert(atomic_load(&preview_deadline_fixture_first_write) > 0
                && (size_t)atomic_load(&preview_deadline_fixture_first_write) < record_size);
        assert(preview_deadline_fixture_bytes[0] == 0);
        for (size_t i = 1; i < record_size; i++) {
            unsigned char expected = i <= (size_t)width * height ? expected_y : 128;
            assert(preview_deadline_fixture_bytes[i] == expected);
        }
        struct stat still_open;
        assert(g_preview_fifo_fd >= 0 && fstat(g_preview_fifo_fd, &still_open) == 0);
        assert(still_open.st_dev == identity.st_dev && still_open.st_ino == identity.st_ino);
    } else {
        assert(atomic_load(&g_preview_stalls) == stalls_before + 1);
        assert(atomic_load(&preview_deadline_fixture_expired_attempts) == 1);
        assert(atomic_load(&preview_deadline_fixture_first_write) > 0
                && (size_t)atomic_load(&preview_deadline_fixture_first_write) < record_size);
        assert(atomic_load(&preview_deadline_fixture_captured) == 0);
        wait_until = now_ms() + 1000;
        while (atomic_load(&g_preview_reader) && now_ms() < wait_until) usleep(1000);
        assert(!atomic_load(&g_preview_reader));
        assert(g_preview_fifo_fd < 0 && !atomic_load(&g_preview_reader));
        usleep((PREVIEW_WRITE_STALL_MS + PREVIEW_OPEN_RETRY_MS + 50) * 1000);
        assert(atomic_load(&g_preview_stalls) == stalls_before + 1
                && "the incomplete tagged FIFO must stay quarantined after one expired EAGAIN");
        assert(lstat(tagged, &identity) == 0 && S_ISFIFO(identity.st_mode));
    }

    g_running = 0;
    notify_event(g_preview_event);
    pthread_join(writer, NULL);
    if (!drain_after_expiry) {
        size_t partial = 0;
        ssize_t n;
        do {
            n = read(reader, preview_deadline_fixture_bytes + partial, record_size - partial);
            if (n > 0) partial += (size_t)n;
        } while (n > 0 && partial < record_size);
        assert(n == 0 && partial > 0 && partial < record_size);
        assert(preview_deadline_fixture_bytes[0] == 0);
        assert(preview_deadline_fixture_bytes[1] == expected_y);
        struct stat still_named;
        assert(fstat(reader, &still_named) == 0 && lstat(tagged, &identity) == 0);
        assert(still_named.st_dev == identity.st_dev && still_named.st_ino == identity.st_ino);
    }
    if (g_preview_fifo_fd >= 0) close(g_preview_fifo_fd);
    g_preview_fifo_fd = -1;
    g_preview_fifo_path = NULL;
    preview_deadline_fixture_reader = -1;
    free(preview_deadline_fixture_bytes);
    preview_deadline_fixture_bytes = NULL;
    preview_deadline_fixture_capacity = 0;
    close(reader);
    assert(unlink(tagged) == 0 && unlink(raw) == 0 && rmdir(dir) == 0);
}

static void preview_writer_rechecks_for_progress_after_deadline(void) {
    run_preview_late_writer_deadline_case(true);
}

static void preview_expired_write_quarantines_partial_tagged_fifo(void) {
    run_preview_late_writer_deadline_case(false);
}

static void preview_quarantines_partial_tagged_fifo_across_legacy_fallback(void) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], raw[PATH_MAX], tagged[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s/uscreen-preview-partial.XXXXXX", tmp ? tmp : "/tmp");
    assert(mkdtemp(dir));
    snprintf(base, sizeof(base), "%s/preview.fifo", dir);
    snprintf(raw, sizeof(raw), "%s.960x600", base);
    snprintf(tagged, sizeof(tagged), "%s.960x600.repeat-v1", base);
    assert(mkfifo(raw, 0600) == 0 && mkfifo(tagged, 0600) == 0);
    int raw_reader = open(raw, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    int old_tagged = open(tagged, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(raw_reader >= 0 && old_tagged >= 0);
    assert(fcntl(old_tagged, F_SETPIPE_SZ, 4096) > 0);

    g_preview_fifo_path = base;
    mode(960, 600, FOURCC('X','R','2','4'));
    memset(g_framebuffer, 255, (size_t)g_fb_size);
    grab_now();
    g_running = 1;
    pthread_t writer;
    assert(pthread_create(&writer, NULL, preview_writer_thread, NULL) == 0);
    assert(read_preview_tag(old_tagged) == 0);
    /* Leave most of the full record blocked; the writer must switch only
       after retiring that incomplete inode. */
    unsigned char first;
    assert(read_white_nv12(raw_reader, 960, 600, &first));
    unsigned char chunk[4096];
    size_t partial_bytes = 0;
    ssize_t count;
    while ((count = read(old_tagged, chunk, sizeof(chunk))) > 0)
        partial_bytes += (size_t)count;
    assert(count == 0 && partial_bytes > 0 && partial_bytes < (size_t)g_packed_size);

    int watch = inotify_init1(IN_NONBLOCK | IN_CLOEXEC);
    assert(watch >= 0 && inotify_add_watch(watch, tagged, IN_OPEN) >= 0);
    assert(close(raw_reader) == 0);
    struct pollfd reopened = { .fd = watch, .events = POLLIN };
    assert(poll(&reopened, 1, PREVIEW_WRITE_STALL_MS + PREVIEW_OPEN_RETRY_MS) == 0
           && "legacy fallback must not clear the incomplete tagged inode");
    assert(close(watch) == 0);

    assert(unlink(tagged) == 0 && mkfifo(tagged, 0600) == 0);
    int replacement = open(tagged, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(replacement >= 0);
    assert(read_preview_tag(replacement) == 0 && read_white_nv12(replacement, 960, 600, &first));
    assert(read_preview_tag(replacement) == 1);

    g_running = 0;
    notify_event(g_preview_event);
    pthread_join(writer, NULL);
    assert(close(old_tagged) == 0 && close(replacement) == 0);
    g_preview_fifo_path = NULL;
    assert(unlink(tagged) == 0 && unlink(raw) == 0 && rmdir(dir) == 0);
    printf("PASS: %zu partial tagged payload bytes stayed on the quarantined inode\n", partial_bytes);
}

static int main_writer_holds_frame(void) {
    pthread_mutex_lock(&g_swap_mutex);
    int busy = g_preview_in_flight != NULL && !g_latest_valid;
    pthread_mutex_unlock(&g_swap_mutex);
    return busy;
}

static void preview_can_read_an_inflight_primary_frame(void) {
    const char *tmp = getenv("TMPDIR");
    char dir[PATH_MAX], base[PATH_MAX], path[PATH_MAX];
    snprintf(dir, sizeof(dir), "%s/uscreen-preview-main-blocked.XXXXXX", tmp ? tmp : "/tmp");
    assert(mkdtemp(dir));
    snprintf(base, sizeof(base), "%s/preview.fifo", dir);
    snprintf(path, sizeof(path), "%s.256x256", base);
    assert(mkfifo(path, 0600) == 0);
    int preview_reader = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    assert(preview_reader >= 0);
    int main_pipe[2];
    assert(pipe2(main_pipe, O_NONBLOCK | O_CLOEXEC) == 0);
    mode(256, 256, FOURCC('X','R','2','4'));
    int capacity = fcntl(main_pipe[1], F_SETPIPE_SZ, 4096);
    assert(capacity > 0 && capacity < g_packed_size);
    black_frame();
    g_framebuffer[g_off_r] = 255;
    grab_now();
    g_capture_fifo_fd = main_pipe[1];
    g_preview_fifo_path = base;
    g_running = 1;
    pthread_t main_writer, preview;
    assert(pthread_create(&main_writer, NULL, writer_thread, NULL) == 0);
    /* A committed first chunk fills the pipe and leaves a real frame tail. */
    struct pollfd written = { .fd = main_pipe[0], .events = POLLIN };
    assert(poll(&written, 1, 1000) == 1 && (written.revents & POLLIN));
    assert(main_writer_holds_frame());
    assert(pthread_create(&preview, NULL, preview_writer_thread, NULL) == 0);
    assert(read_test_frame(preview_reader) == 63);
    assert(main_writer_holds_frame() && "preview must work before the main FIFO releases its frame");

    g_running = 0;
    close(main_pipe[0]);
    notify_writer();
    notify_event(g_preview_event);
    pthread_join(preview, NULL);
    pthread_join(main_writer, NULL);
    if (g_capture_fifo_fd >= 0) close(g_capture_fifo_fd);
    g_capture_fifo_fd = -1;
    close(preview_reader);
    g_preview_fifo_path = NULL;
    assert(unlink(path) == 0 && rmdir(dir) == 0);
}

static void preview_retries_at_the_pacing_deadline(void) {
    atomic_store(&g_preview_dirty, 1);
    long long stamp = now_ms();
    atomic_store(&g_preview_last_ms, stamp);
    struct preview_snapshot sample = {0};
    size_t frame_size = 0;
    long long retry = -1;
    assert(preview_sample_latest(atomic_load(&g_preview_generation),
            &sample, &frame_size, &retry, NULL, 0) == NULL);
    assert(retry == stamp + 111 && sample.data == NULL);
}

static unsigned char *check_unscaled_preview(struct preview_snapshot *sample,
                                              unsigned char *previous) {
    size_t size = 0;
    long long retry = -1;
    atomic_store(&g_preview_last_ms, 0);
    unsigned char *frame = preview_sample_latest(atomic_load(&g_preview_generation),
            sample, &size, &retry, previous, previous ? (size_t)g_packed_size : 0);
    const unsigned char *expected = g_latest_valid ? g_latest : g_write;
    assert(frame && size == (size_t)g_packed_size);
    assert(memcmp(frame, expected, size) == 0);
    assert(sample->data == NULL && sample->capacity == 0);
    assert(!previous || frame == previous);
    return frame;
}

static void paced_preview_coalesces_notifications(void) {
    g_preview_fifo_path = "preview-fixture";
    mode(20, 8, FOURCC('X','R','2','4'));
    atomic_store(&g_preview_reader, 1);
    eventfd_t wake;
    int drained = eventfd_read(g_preview_event, &wake);
    assert(drained == 0 || errno == EAGAIN);

    /* A reader arms the preview before the first desktop grab. */
    assert(!g_preview_source_ready);
    atomic_store(&g_preview_dirty, 1);
    grab_now();
    assert(eventfd_read(g_preview_event, &wake) == 0 && wake == 1);
    struct preview_snapshot sample = {0};
    unsigned char *previous = check_unscaled_preview(&sample, NULL);

    /* Accumulate actual desktop changes while the preview is paced. */
    long long paused_at = now_ms() + 10000;
    atomic_store(&g_preview_last_ms, paused_at);
    for (int i = 0; i < 120; i++) {
        g_framebuffer[(size_t)(i % g_mode_h) * g_mode_stride + g_off_r] ^= 0xff;
        grab_now();
    }
    size_t size = 0;
    long long retry = -1;
    assert(preview_sample_latest(atomic_load(&g_preview_generation), &sample, &size, &retry,
            previous, (size_t)g_packed_size) == NULL);
    assert(retry == paused_at + PREVIEW_PERIOD_MS);
    assert(eventfd_read(g_preview_event, &wake) == 0);
    fprintf(stderr, "Preview wake notifications for 120 captures: %llu\n", (unsigned long long)wake);
    assert(wake == 1);
    assert(check_unscaled_preview(&sample, previous) == previous);

    /* Consuming the pending preview lets the next grab wake the writer. */
    g_framebuffer[g_off_b] ^= 0xff;
    grab_now();
    assert(eventfd_read(g_preview_event, &wake) == 0 && wake == 1);
    assert(check_unscaled_preview(&sample, previous) == previous);
    free(previous);
    atomic_store(&g_preview_reader, 0);
    g_preview_fifo_path = NULL;
}

static void preview_scaled_rows_ignore_padding_and_merge_overlapping_runs(void) {
    unsigned char source[] = {0x05, 0xfe};
    unsigned char scaled = 0;
    /* Two separate source pairs touch the first output pair. Dirty bits
       beyond the ninth source pair must not reach the last output pair. */
    assert(preview_scaled_dirty_rows(&scaled, source, 18, 6));
    assert(scaled == 0x01);
    scaled = 0;
    source[1] |= 1u;
    assert(preview_scaled_dirty_rows(&scaled, source, 18, 6));
    assert(scaled == 0x05);
    scaled = 0;
    source[0] |= 1u << 4;
    assert(!preview_scaled_dirty_rows(&scaled, source, 18, 6));
    assert(scaled == 0x07);

    unsigned char fragmented[] = {0x55, 0x55, 0x55};
    unsigned char reduced[3] = {0};
    assert(!preview_scaled_dirty_rows(reduced, fragmented, 48, 36));
    assert(reduced[0] == 0xff && reduced[1] == 0xff && reduced[2] == 0x03);
    memset(reduced, 0, sizeof(reduced));
    fragmented[2] = 0x15;
    assert(preview_scaled_dirty_rows(reduced, fragmented, 48, 36));
    assert(reduced[0] == 0xff && reduced[1] == 0xff && reduced[2] == 0);
}

static void preview_scaled_rows_match_full_frames(void) {
    const int geometries[][2] = {{1920, 1200}, {1280, 720}, {2560, 1600}};
    struct preview_snapshot sample = {0};
    unsigned char *previous = NULL;
    size_t previous_size = 0;
    g_preview_fifo_path = "preview-fixture";
    atomic_store(&g_preview_reader, 1);
    for (size_t i = 0; i < sizeof(geometries) / sizeof(*geometries); i++) {
        mode(geometries[i][0], geometries[i][1], FOURCC('X','R','2','4'));
        black_frame();
        bool saw_reusable_rows = false;
        for (int step = 0; step < 5; step++) {
            if (step) {
                g_framebuffer[(size_t)(step * 5 + 2) * g_mode_stride + g_off_r] = 255;
                grab_now();
                g_framebuffer[(size_t)(g_mode_h - step - 1) * g_mode_stride + g_off_b] = 255;
                grab_now();  /* Coalesce two changed regions into one preview. */
                unsigned char rows[(PREVIEW_MAX_H / 2 + 7) / 8] = {0};
                saw_reusable_rows |= preview_scaled_dirty_rows(rows, g_preview_dirty_rows,
                        g_out_h, g_preview_h);
            }
            size_t size = 0;
            long long retry = -1;
            atomic_store(&g_preview_last_ms, 0);
            unsigned char *frame = preview_sample_latest(atomic_load(&g_preview_generation),
                    &sample, &size, &retry, previous, previous_size);
            unsigned char *expected = malloc(size);
            assert(frame && expected && size == (size_t)g_preview_w * g_preview_h * 3 / 2);
            assert(scale_preview_once(sample.data, g_out_w, g_out_h,
                    expected, g_preview_w, g_preview_h, NULL));
            assert(memcmp(frame, expected, size) == 0);
            if (previous)
                assert((frame == previous) == (size == previous_size));
            free(expected);
            if (frame != previous) free(previous);
            previous = frame;
            previous_size = size;
        }
        assert(saw_reusable_rows);
    }
    free(previous);
    clear_preview_snapshot(&sample);
    atomic_store(&g_preview_reader, 0);
    g_preview_fifo_path = NULL;
}

static void preview_tracks_committed_rows_across_skipped_frames_and_modes(void) {
    g_preview_fifo_path = "preview-fixture";
    atomic_store(&g_preview_reader, 1);
    mode(8, 12, FOURCC('X','R','2','4'));
    assert(g_preview_dirty_rows);
    for (int i = 0; i < 3; i++) {
        g_framebuffer[10 * g_mode_stride + g_off_r] = i % 2 == 0 ? 255 : 0;
        grab_now();
        consume();
    }
    struct preview_snapshot sample = {0};
    unsigned char changed_rows[g_dirty_bytes];
    unsigned char *previous = check_unscaled_preview(&sample, NULL);

    g_framebuffer[g_off_r] = 255;
    grab_now();
    consume();
    for (int i = 0; i < 3; i++) {
        g_framebuffer[4 * g_mode_stride + g_off_g] = i % 2 == 0 ? 255 : 0;
        if (i == 2) {
            assert(framebuffer_changed(changed_rows));
            assert(!(g_dirty_fill[0] & 1u));
        }
        grab_now();
        consume();
    }
    assert(g_preview_dirty_rows[0] & 1u);
    g_framebuffer[6 * g_mode_stride + g_off_b] = 255;
    assert(framebuffer_changed(changed_rows));
    /* A conversion in progress must not erase the next publication's mask. */
    assert(!(g_preview_dirty_rows[0] & (1u << 3)));
    check_unscaled_preview(&sample, previous);
    grab_now();
    check_unscaled_preview(&sample, previous);

    atomic_store(&g_preview_reader, 0);
    int previous_size = g_packed_size;
    mode(12, 8, FOURCC('X','R','2','4'));
    black_frame();
    assert(g_packed_size == previous_size && g_preview_dirty_rows[0] == 0);
    atomic_store(&g_preview_reader, 1);
    atomic_store(&g_preview_dirty, 1);
    check_unscaled_preview(&sample, previous);
    atomic_store(&g_preview_reader, 0);
    g_preview_fifo_path = NULL;
    free(previous);
}

static void preview_ignores_rows_reconverted_only_to_catch_up(void) {
    g_preview_fifo_path = "preview-fixture";
    atomic_store(&g_preview_reader, 1);
    mode(1920, 1200, FOURCC('X','R','2','4'));
    black_frame();
    use_preview_fixture_clock = true;
    long long stamp = 10000;
    atomic_store(&preview_fixture_now_ms, stamp);
    atomic_store(&g_preview_last_ms, 0);

    struct preview_snapshot sample = {0};
    unsigned int generation = atomic_load(&g_preview_generation);
    size_t size = 0;
    long long retry = -1;
    unsigned char *previous = preview_sample_latest(generation, &sample, &size, &retry, NULL, 0);
    assert(previous && size == 960 * 600 * 3 / 2);

    /* A band is already visible in the preview, but a different rotation
       of the three NV12 buffers still needs its pixels. */
    for (int y = 300; y < 340; y++)
        memset(g_framebuffer + (size_t)y * g_mode_stride, 0x99, (size_t)g_mode_w * 4);
    grab_now();
    consume();
    stamp += PREVIEW_PERIOD_MS;
    atomic_store(&preview_fixture_now_ms, stamp);
    assert(preview_sample_latest(generation, &sample, &size, &retry, previous, size) == previous);
    assert(row_is_dirty(g_dirty_fill, 150));

    sample.check_equal_output = true;
    sample.retry_after_repeat = true;
    atomic_store(&preview_fixture_now_ms, stamp + 1);
    memset(g_framebuffer, 0xff, (size_t)g_mode_w * 4);
    grab_now();
    assert(g_latest_valid);
    int dirty = count_dirty_rows(g_preview_dirty_rows, g_chroma_rows);
    retry = -1;
    unsigned char *frame = preview_sample_latest(generation, &sample, &size, &retry, previous, size);
    fprintf(stderr, "PREVIEW_CATCHUP rows=%d elapsed_ms=1 next_due_ms=%lld sampled=%d\n",
            dirty, retry < 0 ? -1 : retry - stamp, frame != NULL);
    assert(frame == previous && "older NV12 rows hid a new visible change from the early preview");
    assert(dirty == 1 && !sample.equal_output);
    assert(memcmp(sample.data, g_latest, (size_t)g_packed_size) == 0);
    unsigned char *expected = malloc(size);
    assert(expected && scale_preview_once(g_latest, g_out_w, g_out_h, expected, 960, 600, NULL));
    assert(memcmp(frame, expected, size) == 0);

    free(expected);
    free(previous);
    clear_preview_snapshot(&sample);
    use_preview_fixture_clock = false;
    atomic_store(&g_preview_reader, 0);
    g_preview_fifo_path = NULL;
}

static void capture_event_loop_waits_without_timer(void) {
    int controls[2];
    assert(pipe(controls) == 0);
    assert(dup2(controls[0], STDIN_FILENO) == STDIN_FILENO);
    close(controls[0]);
    event_loop_control = controls[1];
    event_loop_drm = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    assert(event_loop_drm >= 0);
    assert(setup_shutdown_signals());
    assert(setenv("USCREEN_FRAME_RATE_CONTROL", "1", 1) == 0);
    run_event_loop(g_handle, 0);
    assert(event_loop_polls == 4 && g_have_mode && g_update_state == UPDATE_WAITING);
    assert(atomic_load(&g_fps) == 90 && g_latest_valid);
    close(event_loop_drm);
    close(event_loop_control);
    puts("CAPTURE_EVENT_LOOP_WAKES_ON_EVENTS");
}

static void mask_row_search_respects_start_and_end(void) {
    unsigned char mask[20];
    for (int bit = 0; bit <= 1; ++bit) {
        memset(mask, bit ? 0 : 0xff, sizeof(mask));
        mask[0] ^= 1u << 3;
        mask[9] ^= 1u << 6;
        mask[19] ^= 1u << 7;
        for (int rows = 0; rows <= (int)sizeof(mask) * 8; ++rows) {
            for (int start = 0; start <= rows; ++start) {
                int wanted = start;
                while (wanted < rows && ((mask[wanted >> 3] >> (wanted & 7)) & 1) != bit)
                    wanted++;
                assert(next_mask_row(mask, start, rows, bit != 0) == wanted);
            }
        }
    }
}

int main(int argc, char **argv) {
    mask_row_search_respects_start_and_end();
    int preview_w, preview_h;
    preview_dimensions(2960, 1848, &preview_w, &preview_h);
    assert(preview_w == 960 && preview_h == 600);
    preview_dimensions(800, 480, &preview_w, &preview_h);
    assert(preview_w == 800 && preview_h == 480);
    const int small_sample[] = {4000, 19000};
    assert(capture_percentile(small_sample, 1, 95) == 4000);
    assert(capture_percentile(small_sample, 2, 50) == 19000);
    assert(capture_percentile(small_sample, 2, 95) == 19000);

    g_writer_event = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    assert(g_writer_event >= 0);
    g_preview_event = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    assert(g_preview_event >= 0);
    const char *test_mode = argc > 1 ? argv[1] : "single";
    if (strcmp(test_mode, "preview-catchup-rows") == 0) {
        preview_ignores_rows_reconverted_only_to_catch_up();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "capture-event-loop") == 0) {
        capture_event_loop_waits_without_timer();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "early-successor-damage") == 0) {
        fifo_advances_two_still_repeats_after_idle();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "preview-wake-coalescing") == 0) {
        paced_preview_coalesces_notifications();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "preview-reader-events") == 0) {
        preview_reader_ignores_unrelated_opens();
        preview_only_reader_gets_static_frame();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "preview-fractional-workspace") == 0) {
        preview_fractional_scale_keeps_thin_strokes_and_chroma();
        fractional_preview_keeps_correct_coverage_across_modes();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "late-writer") == 0) {
        late_writer_rechecks_for_progress_after_deadline();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "expired-eagain") == 0) {
        expired_final_write_quarantines_partial_fifo();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "writer-poll-timeout") == 0) {
        expire_inside_poll = true;
        late_writer_rechecks_for_progress_after_deadline();
        expired_final_write_quarantines_partial_fifo();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "writer-stall") == 0 || strcmp(test_mode, "writer-stall-v2") == 0
            || strcmp(test_mode, "writer-stall-tagged-v2") == 0) {
        stalled_fifo_releases_the_writer(strcmp(test_mode, "writer-stall") != 0,
                                        strcmp(test_mode, "writer-stall-tagged-v2") == 0);
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "preview-late-writer") == 0) {
        preview_writer_rechecks_for_progress_after_deadline();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "preview-expired-eagain") == 0) {
        preview_expired_write_quarantines_partial_tagged_fifo();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "preview-poll-timeout") == 0) {
        expire_inside_poll = true;
        preview_writer_rechecks_for_progress_after_deadline();
        preview_expired_write_quarantines_partial_tagged_fifo();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "preview-first-write") == 0) {
        preview_writer_rechecks_for_progress_after_deadline();
        assert(atomic_load(&preview_initial_polls) == 0 && "preview should try a writable FIFO before polling");
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "preview-quantized-repeat") == 0) {
        preview_repeats_quantization_equivalent_scales();
        preview_equivalent_followup_stays_pending(20, 8);
        preview_equivalent_followup_stays_pending(1920, 1200);
        preview_equivalent_followup_stays_pending(2960, 1848);
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "scale-two-means") == 0) {
        scale_two_means_keep_channel_order_and_rounding();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "nv12-chroma-range") == 0) {
        nv12_chroma_matches_every_rgb_mean();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "preview-repeat") == 0) {
        preview_repeat_fifo_protocol();
        preview_quarantines_partial_tagged_fifo_across_legacy_fallback();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "main-fifo-repeat") == 0) {
        main_fifo_repeat_requires_exact_opt_in();
        main_fifo_repeat_open_selection();
        main_fifo_repeat_protocol();
        run_main_fifo_repeat_protocol(4, 4, false, true, false);
        main_fifo_repeat_partial_writev_preserves_records();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "settled-fifo") == 0) {
        settled_fifo_waits_longer_only_for_the_current_picture();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "parked-capture-fifo") == 0) {
        parked_capture_waits_for_current_size_link(true, true);
        parked_capture_waits_for_current_size_link(false, true);
        parked_capture_waits_for_current_size_link(true, false);
        parked_capture_wakes_for_mode_and_shutdown();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "unchanged-nv12") == 0) {
        packed_dirty_rows_match_a_full_comparison();
        quantized_rgb_changes_do_not_write_a_new_nv12_frame();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "main-fifo-repeat-partial") == 0) {
        main_fifo_repeat_partial_writev_preserves_records();
        close(g_writer_event);
        close(g_preview_event);
        return 0;
    }
    if (strcmp(test_mode, "partial-pool") == 0) {
        /* Fail after one successful worker, then run real conversions and join it. */
        remaining_worker_starts = 1;
        conv_pool_init();
        assert(g_nthreads <= 2);
        remaining_worker_starts = -1;
    } else if (strcmp(test_mode, "pool") == 0 || strcmp(test_mode, "pool2") == 0) {
        if (strcmp(test_mode, "pool2") == 0) g_conv_thread_limit = 2;
        conv_pool_init();
        assert(g_nthreads <= g_conv_thread_limit);
    }
    capture_waits_for_real_desktop_pixels();
    if (strcmp(test_mode, "writer") != 0) {
        static_damage();
        odd_mode_crops_to_even_nv12();
        small_conversions_do_not_wake_the_pool();
        small_scaled_conversions_do_not_wake_the_pool();
        scale_two_means_keep_channel_order_and_rounding();
        display_updates_do_not_wait_for_stream_rate();
        synchronous_rearm_requires_damage_and_yields();
        padding_and_unused_channel();
        comparison_boundaries();
        older_conversion_rows_leave_the_current_rgb_reference_alone();
        rgb_row_hint_keeps_ignored_bytes_and_other_columns_separate();
        buffer_rotation_and_mode();
        scaled_pixels();
        lagging_writer();
        rotated_fill_copies_the_inflight_frame_without_waking_workers();
        vectorized_colour_blocks();
        packed_dirty_rows_match_a_full_comparison();
    }
    fifo_keepalive();
    settled_fifo_waits_longer_only_for_the_current_picture();
    quantized_rgb_changes_do_not_write_a_new_nv12_frame();
    fifo_advances_only_first_still_repeat_after_idle();
    fifo_advances_two_still_repeats_after_idle();
    full_fifo_keeps_new_damage_ahead_of_early_repeat(244, 96, 24);
    full_fifo_keeps_new_damage_ahead_of_early_repeat(246, 24, 96);
    fifo_reopen_replays_static_frame();
    main_fifo_repeat_partial_writev_preserves_records();
    stalled_fifo_releases_the_writer(false, false);
    stalled_fifo_releases_the_writer(true, false);
    stalled_fifo_releases_the_writer(true, true);
    late_writer_rechecks_for_progress_after_deadline();
    expired_final_write_quarantines_partial_fifo();
    fifo_uses_latest_frame_at_pacing_deadline();
    bool newest_at_30hz = fifo_uses_latest_frame_when_first_byte_can_start(640, 480, 30);
    bool newest_at_120hz = fifo_uses_latest_frame_when_first_byte_can_start(1920, 1200, 120);
    assert(newest_at_30hz && newest_at_120hz && "new damage must win before the first byte can start");
    fifo_reports_raw_frame_identity();
    full_metadata_pipe_does_not_stall_frames();
    mode_change_does_not_wait_for_an_inflight_frame();
    fifo_never_sends_a_new_geometry_to_the_old_reader();
    no_reference_memory();
    preview_half_scale_averages_luma_and_separate_chroma();
    preview_fractional_scale_keeps_thin_strokes_and_chroma();
    check_preview_integer_scale(3);
    check_preview_integer_scale(4);
    check_preview_three_phase_filter(8);
    check_preview_three_phase_filter(16);
    blocked_preview_never_stalls_main_fifo();
    preview_only_reader_gets_static_frame();
    preview_repeats_quantization_equivalent_scales();
    preview_equivalent_followup_stays_pending(20, 8);
    preview_equivalent_followup_stays_pending(1920, 1200);
    preview_equivalent_followup_stays_pending(2960, 1848);
    preview_repeat_fifo_protocol();
    preview_writer_rechecks_for_progress_after_deadline();
    preview_expired_write_quarantines_partial_tagged_fifo();
    preview_quarantines_partial_tagged_fifo_across_legacy_fallback();
    preview_can_read_an_inflight_primary_frame();
    preview_retries_at_the_pacing_deadline();
    paced_preview_coalesces_notifications();
    preview_scaled_rows_ignore_padding_and_merge_overlapping_runs();
    preview_scaled_rows_match_full_frames();
    preview_tracks_committed_rows_across_skipped_frames_and_modes();
    pthread_mutex_lock(&g_pool_mtx);
    g_pool_shutdown = 1;
    pthread_cond_broadcast(&g_pool_go);
    pthread_mutex_unlock(&g_pool_mtx);
    for (int i = 1; i < g_nthreads; i++) pthread_join(g_pool[i], NULL);
    close(g_writer_event);
    close(g_preview_event);
    puts("PASS: false damage stays idle; RGB changes, buffer rotation, modes and scaling remain correct");
    return 0;
}
