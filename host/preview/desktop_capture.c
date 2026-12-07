/* Full-quality physical X11 mirror. Pixels cross the helper boundary as AVC only. */
#include "preview_encoder.h"
#include <libavdevice/avdevice.h>
#include <libavfilter/avfilter.h>
#include <libavfilter/buffersink.h>
#include <libavfilter/buffersrc.h>
#include <libavutil/imgutils.h>
#include <libavutil/opt.h>
#include <libavutil/time.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum { DESKTOP_FPS = 30, MAX_DUPLICATE_DROPS = 4 };
enum { VISIBLE_COMPARE_BLOCK_BYTES = 256 };

struct DesktopGeometry {
    int x, y, width, height, output_width, output_height;
};

static bool number(const char *text, int *out)
{
    char *end;
    errno = 0;
    long value = strtol(text, &end, 10);
    if (errno || end == text || *end || value < 0 || value > INT_MAX)
        return false;
    *out = (int)value;
    return true;
}

static bool open_capture(AVFormatContext **capture, const AVInputFormat *format, const char *display,
                         const struct DesktopGeometry *geometry)
{
    char size[32], left[16], top[16];
    snprintf(size, sizeof(size), "%dx%d", geometry->width, geometry->height);
    snprintf(left, sizeof(left), "%d", geometry->x);
    snprintf(top, sizeof(top), "%d", geometry->y);
    AVDictionary *options = NULL;
    bool result = av_ok(av_dict_set(&options, "framerate", "30", 0), "set X11 capture rate")
        && av_ok(av_dict_set(&options, "video_size", size, 0), "set X11 capture size")
        && av_ok(av_dict_set(&options, "grab_x", left, 0), "set X11 capture x")
        && av_ok(av_dict_set(&options, "grab_y", top, 0), "set X11 capture y")
        && av_ok(av_dict_set(&options, "draw_mouse", "1", 0), "enable X11 pointer capture")
        && av_ok(avformat_open_input(capture, display, format, &options), "open X11 capture");
    if (result && (av_dict_count(options) || (*capture)->nb_streams != 1
            || (*capture)->streams[0]->codecpar->codec_id != AV_CODEC_ID_RAWVIDEO
            || (*capture)->streams[0]->codecpar->format != AV_PIX_FMT_BGR0)) {
        fputs("preview encoder: unsupported X11 capture format\n", stderr);
        result = false;
    }
    av_dict_free(&options);
    return result;
}

static bool open_conversion(AVFilterGraph *graph, AVFilterContext **source, AVFilterContext **sink,
                            const struct DesktopGeometry *geometry, AVRational clock)
{
    char input[160], filters[144];
    snprintf(input, sizeof(input), "video_size=%dx%d:pix_fmt=bgr0:time_base=%d/%d:pixel_aspect=1/1:frame_rate=30/1",
             geometry->width, geometry->height, clock.num, clock.den);
    snprintf(filters, sizeof(filters), "scale=%d:%d:flags=fast_bilinear:out_color_matrix=bt709,format=yuv420p",
             geometry->output_width, geometry->output_height);
    AVFilterInOut *in = avfilter_inout_alloc(), *out = avfilter_inout_alloc();
    bool result = in && out
        && av_ok(avfilter_graph_create_filter(source, avfilter_get_by_name("buffer"), "source", input, NULL, graph), "open X11 filter input")
        && av_ok(avfilter_graph_create_filter(sink, avfilter_get_by_name("buffersink"), "sink", NULL, NULL, graph), "open X11 filter output");
    if (result) {
        out->name = av_strdup("in"); out->filter_ctx = *source;
        in->name = av_strdup("out"); in->filter_ctx = *sink;
        result = in->name && out->name
            && av_ok(avfilter_graph_parse_ptr(graph, filters, &in, &out, NULL), "parse X11 conversion")
            && av_ok(avfilter_graph_config(graph, NULL), "configure X11 conversion");
    }
    avfilter_inout_free(&in);
    avfilter_inout_free(&out);
    return result;
}

static bool open_desktop_codec(AVCodecContext **out, const AVCodec *encoder, const struct DesktopGeometry *geometry)
{
    AVCodecContext *codec = avcodec_alloc_context3(encoder);
    if (!codec) return false;
    *out = codec;
    codec->width = geometry->output_width;
    codec->height = geometry->output_height;
    codec->pix_fmt = AV_PIX_FMT_YUV420P;
    codec->framerate = (AVRational){DESKTOP_FPS, 1};
    codec->time_base = (AVRational){1, DESKTOP_FPS};
    codec->max_b_frames = 0;
    codec->gop_size = DESKTOP_FPS;
    codec->keyint_min = 1;
    codec->thread_count = 2;
    codec->rc_max_rate = 8000000;
    codec->rc_buffer_size = 1000000;
    codec->colorspace = AVCOL_SPC_BT709;
    codec->color_range = AVCOL_RANGE_MPEG;
    return av_ok(av_opt_set(codec->priv_data, "preset", "superfast", 0), "set x264 preset")
        && av_ok(av_opt_set(codec->priv_data, "tune", "zerolatency", 0), "set x264 tune")
        && av_ok(av_opt_set(codec->priv_data, "crf", "23", 0), "set x264 CRF")
        && av_ok(av_opt_set_int(codec->priv_data, "forced-idr", 1, 0), "enable explicit IDRs")
        && av_ok(av_opt_set(codec->priv_data, "x264-params", "scenecut=0:repeat-headers=1", 0), "set x264 options")
        && av_ok(avcodec_open2(codec, encoder, NULL), "open desktop x264");
}

/* Return the first changed block, ignoring the unspecified fourth byte of BGR0. */
static size_t first_visible_change(const uint8_t *a, const uint8_t *b, size_t start, size_t end)
{
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    const uint32_t mask = UINT32_C(0x00ffffff);
#else
    const uint32_t mask = UINT32_C(0xffffff00);
#endif
    for (; start < end; start += VISIBLE_COMPARE_BLOCK_BYTES) {
        size_t block_end = end - start < VISIBLE_COMPARE_BLOCK_BYTES ? end : start + VISIBLE_COMPARE_BLOCK_BYTES;
        uint32_t difference = 0;
        for (size_t x = start; x < block_end; x += 4) {
            uint32_t left, right;
            memcpy(&left, a + x, sizeof(left));
            memcpy(&right, b + x, sizeof(right));
            difference |= left ^ right;
        }
        if (difference & mask) return start;
    }
    return end;
}

static bool same_pixels(const uint8_t *a, const uint8_t *b, size_t bytes, size_t recent_changes[2])
{
    /* A caret and a status counter can take turns changing separate regions.
     * Keep their hints across identical pictures, but require a visible
     * difference in the current picture before skipping the full comparison. */
    for (size_t i = 0; i < 2; i++) {
        const size_t probe = recent_changes[i];
        if (probe >= bytes) continue;
        const size_t end = bytes - probe < VISIBLE_COMPARE_BLOCK_BYTES ? bytes : probe + VISIBLE_COMPARE_BLOCK_BYTES;
        if (first_visible_change(a, b, probe, end) != end) {
            if (i != 0) {
                recent_changes[1] = recent_changes[0];
                recent_changes[0] = probe;
            }
            return false;
        }
    }

    const size_t chunk = 1024;
    for (size_t start = 0; start < bytes; start += chunk) {
        size_t remaining = bytes - start;
        size_t length = remaining < chunk ? remaining : chunk;
        /* Skip equal packed bytes. One mismatch switches the rest of the
         * picture to the visible-byte scan, even if the padding keeps changing. */
        if (memcmp(a + start, b + start, length) != 0) {
            size_t change = first_visible_change(a, b, start, bytes);
            if (change != bytes) {
                recent_changes[1] = recent_changes[0];
                recent_changes[0] = change;
                return false;
            }
            break;
        }
    }
    return true;
}

static bool stream_desktop(AVFormatContext *capture, AVCodecContext *codec,
                           const struct DesktopGeometry *geometry, int bytes)
{
    AVFormatContext *muxer = NULL;
    AVFilterGraph *graph = avfilter_graph_alloc();
    AVFilterContext *source = NULL, *sink = NULL;
    AVPacket *sample = av_packet_alloc(), *previous = av_packet_alloc(), *encoded = av_packet_alloc();
    AVFrame *input = av_frame_alloc(), *output = av_frame_alloc();
    const AVRational clock = AV_TIME_BASE_Q;
    bool result = false;
    if (!graph || !sample || !previous || !encoded || !input || !output
            || !open_conversion(graph, &source, &sink, geometry, clock)) goto done;

    int dropped = 0;
    size_t recent_changes[2] = {SIZE_MAX, SIZE_MAX};
    int64_t first_arrival = AV_NOPTS_VALUE, last_picture = -1, last_keyframe = -DESKTOP_FPS;
    while (true) {
        int status = av_read_frame(capture, sample);
        if (status == AVERROR_EOF) {
            result = !muxer || av_ok(av_write_trailer(muxer), "finish desktop AVI");
            break;
        }
        if (!av_ok(status, "read X11 picture")) break;
        if (sample->stream_index != 0 || !sample->buf || sample->size != bytes || sample->pts == AV_NOPTS_VALUE) {
            fputs("preview encoder: invalid packed X11 picture\n", stderr);
            break;
        }
        /* x11grab paces monotonically, but its packet PTS uses the wall clock. */
        const int64_t arrival = av_gettime_relative();
        if (first_arrival == AV_NOPTS_VALUE) first_arrival = arrival;
        /* Match VFR behavior when adjacent capture timestamps round to the same tick. */
        bool duplicate = previous->buf && same_pixels(sample->data, previous->data, bytes, recent_changes);
        if (duplicate && dropped < MAX_DUPLICATE_DROPS) {
            dropped++;
            av_packet_unref(sample);
            continue;
        }
        dropped = 0;
        av_packet_unref(previous);
        av_packet_move_ref(previous, sample);
        const int64_t elapsed = av_sat_sub64(arrival, first_arrival);
        const int64_t tick = av_rescale_q(elapsed, clock, codec->time_base);
        /* Invalidate the conversion even when the changed sample shares a tick. */
        if (!duplicate) av_frame_unref(output);
        if (tick <= last_picture) continue;
        if (!output->buf[0]) {
            input->format = AV_PIX_FMT_BGR0;
            input->width = geometry->width;
            input->height = geometry->height;
            input->pts = elapsed;
            input->data[0] = previous->data;
            input->linesize[0] = 4 * geometry->width;
            input->buf[0] = av_buffer_ref(previous->buf);
            if (!input->buf[0] || !av_ok(av_buffersrc_add_frame_flags(source, input, 0), "queue packed X11 picture")
                    || !av_ok(av_buffersink_get_frame(sink, output), "convert X11 picture")) break;
        }

        last_picture = tick;
        output->pts = tick;
        output->pict_type = AV_PICTURE_TYPE_NONE;
        if (tick - last_keyframe >= DESKTOP_FPS) {
            output->pict_type = AV_PICTURE_TYPE_I;
            last_keyframe = tick;
        }
        /* Publish AVI only once the capture contract and first picture are verified. */
        if ((!muxer && !open_avi(&muxer, codec)) || !write_picture(codec, muxer, output, encoded)) break;
    }
done:
    if (muxer && muxer->pb) avio_closep(&muxer->pb);
    avformat_free_context(muxer);
    avfilter_graph_free(&graph);
    av_packet_free(&sample);
    av_packet_free(&previous);
    av_packet_free(&encoded);
    av_frame_free(&input);
    av_frame_free(&output);
    return result;
}

int desktop_full(int argc, char **argv)
{
    av_log_set_level(AV_LOG_WARNING);
    avdevice_register_all();
    const AVInputFormat *format = av_find_input_format("x11grab");
    const AVCodec *encoder = avcodec_find_encoder_by_name("libx264");
    if (!format || !encoder || !av_guess_format("avi", NULL, NULL) || !avio_find_protocol_name("pipe:1")
            || !avfilter_get_by_name("buffer") || !avfilter_get_by_name("buffersink")
            || !avfilter_get_by_name("format") || !avfilter_get_by_name("scale")) return 1;
    if (argc == 2 && !strcmp(argv[1], "--check-desktop-full")) {
        puts("desktop-packed-v1");
        return 0;
    }
    struct DesktopGeometry geometry;
    if (argc != 9 || strcmp(argv[1], "--desktop-full") || !number(argv[3], &geometry.x)
            || !number(argv[4], &geometry.y) || !number(argv[5], &geometry.width)
            || !number(argv[6], &geometry.height) || !number(argv[7], &geometry.output_width)
            || !number(argv[8], &geometry.output_height) || (geometry.output_width | geometry.output_height) & 1)
        return 2;
    int bytes = av_image_get_buffer_size(AV_PIX_FMT_BGR0, geometry.width, geometry.height, 1);
    if (bytes <= 0 || av_image_check_size(geometry.output_width, geometry.output_height, 0, NULL) < 0)
        return 2;

    AVFormatContext *capture = NULL;
    AVCodecContext *codec = NULL;
    bool result = open_capture(&capture, format, argv[2], &geometry) && open_desktop_codec(&codec, encoder, &geometry)
        && stream_desktop(capture, codec, &geometry, bytes);
    avcodec_free_context(&codec);
    avformat_close_input(&capture);
    return result ? 0 : 1;
}
