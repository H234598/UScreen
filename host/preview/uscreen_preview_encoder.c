/* Optional AVC encoder for 960x600 EVDI mirror captures. */
#include "preview_encoder.h"
#include <libavutil/error.h>
#include <libavutil/frame.h>
#include <libavutil/log.h>
#include <libavutil/opt.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum {
    WIDTH = 960,
    HEIGHT = 600,
    ALIGNED_HEIGHT = (HEIGHT + 15) / 16 * 16,
    LUMA_BYTES = WIDTH * HEIGHT,
    FRAME_BYTES = LUMA_BYTES * 3 / 2,
    FPS = 9,
    GOP = 8,
    MAX_RATE = 220000,
    VBV_BUFFER = 64000,
    BLOCK = 16,
    BLOCK_COLUMNS = WIDTH / BLOCK,
    BLOCK_ROWS = (HEIGHT + BLOCK - 1) / BLOCK,
    MAX_REGIONS = 32,
    MIN_BLOCK_DAMAGE = 4,
    MIN_LUMA_CHANGE = 16,
    MAX_LUMA_DAMAGE = LUMA_BYTES / 200,
};

bool av_ok(int result, const char *operation)
{
    if (result >= 0)
        return true;
    char error[AV_ERROR_MAX_STRING_SIZE];
    av_strerror(result, error, sizeof(error));
    fprintf(stderr, "preview encoder: %s: %s\n", operation, error);
    return false;
}

static bool open_codec(AVCodecContext **out, bool high_quality)
{
    const AVCodec *encoder = avcodec_find_encoder_by_name("libx264");
    if (!encoder) {
        fputs("preview encoder: libx264 is unavailable\n", stderr);
        return false;
    }
    AVCodecContext *codec = avcodec_alloc_context3(encoder);
    if (!codec) {
        fputs("preview encoder: cannot allocate codec\n", stderr);
        return false;
    }
    *out = codec;
    codec->width = WIDTH;
    /* Legacy Mali-400 native windows import YV12 chroma using a 16-row
       aligned height. Expose that height in the wired rendition's SPS. */
    codec->height = high_quality ? ALIGNED_HEIGHT : HEIGHT;
    codec->pix_fmt = AV_PIX_FMT_NV12;
    codec->framerate = (AVRational){FPS, 1};
    codec->time_base = (AVRational){1, FPS};
    codec->max_b_frames = 0;
    codec->gop_size = GOP;
    codec->keyint_min = GOP;
    codec->thread_count = 1;
    codec->rc_max_rate = high_quality ? 800000 : MAX_RATE;
    codec->rc_buffer_size = high_quality ? 192000 : VBV_BUFFER;
    codec->colorspace = AVCOL_SPC_BT709;
    codec->color_range = AVCOL_RANGE_MPEG;
    codec->color_primaries = AVCOL_PRI_BT709;
    codec->color_trc = AVCOL_TRC_BT709;
    return av_ok(av_opt_set(codec->priv_data, "preset", "fast", 0), "set x264 preset")
        && av_ok(av_opt_set(codec->priv_data, "tune", "zerolatency", 0), "set x264 tune")
        && av_ok(av_opt_set(codec->priv_data, "crf", high_quality ? "22" : "30", 0), "set x264 CRF")
        && av_ok(av_opt_set_int(codec->priv_data, "forced-idr", 1, 0), "enable explicit IDRs")
        && av_ok(av_opt_set(codec->priv_data, "x264-params",
            "scenecut=0:repeat-headers=1:aq-strength=0.8", 0), "set x264 options")
        && av_ok(avcodec_open2(codec, encoder, NULL), "open libx264");
}

bool open_avi(AVFormatContext **out, const AVCodecContext *codec)
{
    if (!av_ok(avformat_alloc_output_context2(out, NULL, "avi", "pipe:1"), "allocate AVI muxer"))
        return false;
    AVFormatContext *muxer = *out;
    AVStream *video = avformat_new_stream(muxer, NULL);
    if (!video) {
        fputs("preview encoder: cannot allocate AVI video stream\n", stderr);
        return false;
    }
    video->avg_frame_rate = codec->framerate;
    video->r_frame_rate = codec->framerate;
    video->time_base = codec->time_base;
    muxer->flags |= AVFMT_FLAG_FLUSH_PACKETS;
    return av_ok(avcodec_parameters_from_context(video->codecpar, codec), "set AVI codec")
        && av_ok(avio_open(&muxer->pb, "pipe:1", AVIO_FLAG_WRITE), "open AVI output")
        && av_ok(avformat_write_header(muxer, NULL), "write AVI header");
}

struct picture_changes {
    bool changed;
    unsigned regions;
};

/* A local edit can spend more bits on its altered glyph blocks. Skip broad
 * changes and send identical copies at the original rate-control settings. */
static struct picture_changes analyze_picture(const uint8_t *previous, const uint8_t *pixels,
                                              AVRegionOfInterest regions[MAX_REGIONS])
{
    unsigned changed = 0;
    struct picture_changes result = {0};
    for (int band = 0; band < BLOCK_ROWS; ++band) {
        int first = band * BLOCK;
        int end = first + BLOCK < HEIGHT ? first + BLOCK : HEIGHT;
        int start = first * WIDTH;
        if (memcmp(previous + start, pixels + start, (size_t)(end - first) * WIDTH) == 0)
            continue;

        result.changed = true;
        uint8_t damage[BLOCK_COLUMNS] = {0};
        for (int y = first; y < end; ++y) {
            int row = y * WIDTH;
            if (memcmp(previous + row, pixels + row, WIDTH) == 0)
                continue;
            for (int block_x = 0; block_x < BLOCK_COLUMNS; ++block_x) {
                int left = row + block_x * BLOCK;
                if (memcmp(previous + left, pixels + left, BLOCK) == 0)
                    continue;
                unsigned block_damage = 0;
                for (int x = 0; x < BLOCK; ++x)
                    block_damage += abs((int)pixels[left + x] - previous[left + x]) >= MIN_LUMA_CHANGE;
                changed += block_damage;
                if (changed > MAX_LUMA_DAMAGE)
                    return (struct picture_changes){ .changed = true };
                unsigned total = damage[block_x] + block_damage;
                damage[block_x] = total < MIN_BLOCK_DAMAGE ? total : MIN_BLOCK_DAMAGE;
            }
        }

        // All rows of this band are now accounted for. A later band can
        // only add regions, so stop scanning once the limit is exceeded.
        for (int x = 0; x < BLOCK_COLUMNS; ++x) {
            if (damage[x] < MIN_BLOCK_DAMAGE)
                continue;
            if (result.regions == MAX_REGIONS)
                return (struct picture_changes){ .changed = true };
            regions[result.regions++] = (AVRegionOfInterest) {
                .self_size = sizeof(AVRegionOfInterest),
                .top = first,
                .bottom = end,
                .left = x * BLOCK,
                .right = (x + 1) * BLOCK,
                .qoffset = {-6, 51},
            };
        }
    }
    /* ROI uses luma only, but chroma can change without any luma damage. */
    result.changed = result.changed || memcmp(previous + LUMA_BYTES, pixels + LUMA_BYTES,
                                              FRAME_BYTES - LUMA_BYTES) != 0;
    return result;
}

static void copy_preview_plane(uint8_t *destination, int stride, int rows,
                               const uint8_t *pixels, int source_rows)
{
    if (stride == WIDTH) {
        if (rows == source_rows) {
            memcpy(destination, pixels, (size_t)source_rows * WIDTH);
            return;
        }

        int extra_rows = rows - source_rows;
        if (extra_rows > 0 && source_rows % extra_rows == 0) {
            // The 600-to-608 and 300-to-304 mappings repeat the first row
            // of each 75-row group, then copy that group without gaps.
            size_t group_bytes = (size_t)(source_rows / extra_rows) * WIDTH;
            for (int group = 0; group < extra_rows; ++group) {
                memcpy(destination, pixels, WIDTH);
                memcpy(destination + WIDTH, pixels, group_bytes);
                destination += WIDTH + group_bytes;
                pixels += group_bytes;
            }
            return;
        }
    }

    for (int y = 0; y < rows; ++y) {
        int source_y = y * source_rows / rows;
        memcpy(destination + y * stride, pixels + source_y * WIDTH, WIDTH);
    }
}

static bool prepare_frame(AVFrame *frame, const uint8_t *pixels, bool unchanged,
                          const AVRegionOfInterest regions[MAX_REGIONS], unsigned count)
{
    av_frame_remove_side_data(frame, AV_FRAME_DATA_REGIONS_OF_INTEREST);
    if (!unchanged) {
        if (!av_ok(av_frame_make_writable(frame), "prepare NV12 frame"))
            return false;
        /* Scale across the whole visible surface so normalized mirror input
           still reaches the same place after the height alignment. */
        copy_preview_plane(frame->data[0], frame->linesize[0], frame->height, pixels, HEIGHT);
        copy_preview_plane(frame->data[1], frame->linesize[1], frame->height / 2,
                           pixels + LUMA_BYTES, HEIGHT / 2);
    }

    if (count == 0)
        return true;
    size_t bytes = count * sizeof(*regions);
    AVFrameSideData *side = av_frame_new_side_data(frame, AV_FRAME_DATA_REGIONS_OF_INTEREST, bytes);
    if (!side) {
        fputs("preview encoder: cannot allocate regions of interest\n", stderr);
        return false;
    }
    AVRegionOfInterest *scaled = (AVRegionOfInterest *)side->data;
    for (unsigned i = 0; i < count; ++i) {
        scaled[i] = regions[i];
        scaled[i].top = regions[i].top * frame->height / HEIGHT;
        scaled[i].bottom = (regions[i].bottom * frame->height + HEIGHT - 1) / HEIGHT;
    }
    return true;
}

bool write_picture(AVCodecContext *codec, AVFormatContext *muxer, AVFrame *frame, AVPacket *packet)
{
    if (!av_ok(avcodec_send_frame(codec, frame), "encode video frame")
            || !av_ok(avcodec_receive_packet(codec, packet), "get immediate AVC frame"))
        return false;
    if (packet->pts != frame->pts) {
        fputs("preview encoder: AVC frame has an unexpected timestamp\n", stderr);
        return false;
    }
    AVStream *video = muxer->streams[0];
    packet->stream_index = video->index;
    av_packet_rescale_ts(packet, codec->time_base, video->time_base);
    if (!av_ok(av_write_frame(muxer, packet), "write AVI frame"))
        return false;
    avio_flush(muxer->pb);
    if (!av_ok(muxer->pb->error, "flush AVI frame"))
        return false;
    av_packet_unref(packet);
    if (avcodec_receive_packet(codec, packet) != AVERROR(EAGAIN)) {
        fputs("preview encoder: expected exactly one AVC frame per input\n", stderr);
        return false;
    }
    return true;
}

static bool encode(AVCodecContext *codec, bool repeat_input)
{
    bool success = false;
    AVFrame *frame = av_frame_alloc();
    AVPacket *packet = av_packet_alloc();
    AVFormatContext *muxer = NULL;
    uint8_t *pixels = malloc(FRAME_BYTES);
    uint8_t *previous = malloc(FRAME_BYTES);
    if (!frame || !packet || !pixels || !previous) {
        fputs("preview encoder: cannot allocate frame buffers\n", stderr);
        goto done;
    }
    frame->width = codec->width;
    frame->height = codec->height;
    frame->format = codec->pix_fmt;
    frame->colorspace = codec->colorspace;
    frame->color_range = codec->color_range;
    frame->color_primaries = codec->color_primaries;
    frame->color_trc = codec->color_trc;
    if (!av_ok(av_frame_get_buffer(frame, 32), "allocate NV12 frame") || !open_avi(&muxer, codec))
        goto done;

    unsigned same_picture_frames = 0;
    AVRegionOfInterest regions[MAX_REGIONS];
    unsigned successor_regions = 0;
    for (int64_t index = 0;; ++index) {
        /* In repeat mode, a zero tag carries a full frame and one reuses the last frame. */
        int kind = repeat_input ? fgetc(stdin) : 0;
        if (kind == EOF && !ferror(stdin))
            break;
        bool repeat = kind == 1 && index > 0;
        size_t bytes = kind == 0 ? fread(pixels, 1, FRAME_BYTES, stdin) : 0;
        if (ferror(stdin)) {
            perror("preview encoder: read NV12 input");
            goto done;
        }
        if (kind != 0 && !repeat) {
            fputs("preview encoder: invalid repeat input tag\n", stderr);
            goto done;
        }
        if (bytes == 0 && !repeat_input)
            break;
        if (!repeat && bytes != FRAME_BYTES) {
            fprintf(stderr, "preview encoder: partial NV12 frame (%zu of %d bytes)\n", bytes, FRAME_BYTES);
            goto done;
        }
        frame->pts = index;
        struct picture_changes changes = { .changed = !repeat };
        if (index && !repeat)
            changes = analyze_picture(previous, pixels, regions);
        bool unchanged = !changes.changed;
        if (unchanged) {
            changes.regions = successor_regions;
            successor_regions = 0;
        } else {
            // Give the first successor one more chance to refine a local edit.
            successor_regions = changes.regions;
        }
        // A viewer may omit a static run after one GOP of refinement. The
        // first changed picture must not depend on any omitted frame.
        frame->pict_type = !unchanged && same_picture_frames >= GOP ? AV_PICTURE_TYPE_I : AV_PICTURE_TYPE_NONE;
        if (!unchanged)
            same_picture_frames = 1;
        else if (same_picture_frames < GOP)
            ++same_picture_frames;
        if (!prepare_frame(frame, pixels, unchanged, regions, changes.regions)
                || !write_picture(codec, muxer, frame, packet))
            goto done;
        if (!repeat) {
            uint8_t *swap = pixels;
            pixels = previous;
            previous = swap;
        }
    }
    if (!av_ok(avcodec_send_frame(codec, NULL), "drain AVC encoder"))
        goto done;
    if (avcodec_receive_packet(codec, packet) != AVERROR_EOF) {
        fputs("preview encoder: unexpected delayed AVC frame\n", stderr);
        goto done;
    }
    success = av_ok(av_write_trailer(muxer), "finish AVI output");

done:
    if (muxer && muxer->pb && !av_ok(avio_closep(&muxer->pb), "close AVI output"))
        success = false;
    avformat_free_context(muxer);
    av_packet_free(&packet);
    av_frame_free(&frame);
    free(pixels);
    free(previous);
    return success;
}

int main(int argc, char **argv)
{
#ifdef USCREEN_DESKTOP_CAPTURE
    if (argc > 1 && (!strcmp(argv[1], "--desktop-full") || !strcmp(argv[1], "--check-desktop-full")))
        return desktop_full(argc, argv);
#endif
    bool high_quality = argc > 1 && strcmp(argv[1], "--high-quality") == 0;
    int next = high_quality ? 2 : 1;
    bool repeat_input = argc > next && strcmp(argv[next], "--repeat-input") == 0;
    next += repeat_input;
    bool check = argc > next && strcmp(argv[next], "--check") == 0;
    if (argc != next + check) {
        fputs("usage: uscreen-preview-encoder [--high-quality] [--repeat-input] [--check]\n", stderr);
        return 2;
    }
    av_log_set_level(AV_LOG_WARNING);
    if (!av_guess_format("avi", NULL, NULL) || !avio_find_protocol_name("pipe:1")) {
        fputs("preview encoder: AVI or stdio unavailable\n", stderr);
        return 1;
    }
    AVCodecContext *codec = NULL;
    bool success = open_codec(&codec, high_quality) && (check || encode(codec, repeat_input));
    avcodec_free_context(&codec);
    if (success && check)
        puts(repeat_input ? "repeat-input-v1" : "static-resume-v1");
    return success ? 0 : 1;
}
