#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <sys/uio.h>
#include <unistd.h>

#include <pipewire/pipewire.h>
#include <spa/param/audio/format-utils.h>
#include <spa/utils/ringbuffer.h>

/* Room for the usual maximum graph block at 48 kHz, stereo S16. */
#define PCM_CAPACITY (8192u * 4u)

struct recorder {
    struct pw_main_loop *main_loop;
    struct pw_loop *loop;
    struct pw_stream *stream;
    struct spa_source *ready;
    struct spa_source *output;
    struct spa_ringbuffer pending;
    uint8_t pcm[PCM_CAPACITY];
    atomic_uint overruns;
    atomic_bool flush_requested;
    int error;
    bool stopping;
    bool waiting_for_output;  /* Only accessed on the main loop, not the capture thread. */
};

static void request_flush(struct recorder *r)
{
    if (!atomic_exchange_explicit(&r->flush_requested, true, memory_order_release))
        pw_loop_signal_event(r->loop, r->ready);
}

static void capture(void *userdata)
{
    struct recorder *r = userdata;
    struct pw_buffer *buffer;
    bool notify = false;
    while ((buffer = pw_stream_dequeue_buffer(r->stream)) != NULL) {
        const struct spa_buffer *audio = buffer->buffer;
        const struct spa_data *pcm = audio->n_datas > 0 ? &audio->datas[0] : NULL;
        if (pcm && pcm->data && pcm->chunk) {
            const uint32_t offset = SPA_MIN(pcm->chunk->offset, pcm->maxsize);
            const uint32_t size = SPA_MIN(pcm->chunk->size, pcm->maxsize - offset);
            uint32_t index;
            const uint32_t pending = spa_ringbuffer_get_write_index(&r->pending, &index);
            const uint32_t copy = SPA_MIN(size, PCM_CAPACITY - pending) & ~3u;
            if (copy > 0) {
                spa_ringbuffer_write_data(&r->pending, r->pcm, PCM_CAPACITY, index % PCM_CAPACITY,
                                          SPA_PTROFF(pcm->data, offset, const void), copy);
                spa_ringbuffer_write_update(&r->pending, index + copy);
                notify = true;
            }
            if (copy < size)
                atomic_fetch_add_explicit(&r->overruns, 1, memory_order_relaxed);
        }
        pw_stream_queue_buffer(r->stream, buffer);
    }
    if (notify) request_flush(r);
}

static void watch_output(struct recorder *r, bool blocked)
{
    if (r->waiting_for_output == blocked) return;
    const int result = pw_loop_update_io(r->loop, r->output, blocked ? SPA_IO_OUT : 0);
    if (result < 0) {
        fprintf(stderr, "Could not monitor PCM output: %s\n", strerror(-result));
        r->error = 1;
        pw_main_loop_quit(r->main_loop);
        return;
    }
    r->waiting_for_output = blocked;
}

static void flush_output(struct recorder *r)
{
    uint32_t index;
    int32_t pending;
    while ((pending = spa_ringbuffer_get_read_index(&r->pending, &index)) > 0) {
        const uint32_t offset = index % PCM_CAPACITY;
        const uint32_t count = SPA_MIN((uint32_t)pending, PCM_CAPACITY - offset);
        ssize_t written;
        if (count < (uint32_t)pending) {
            const struct iovec pieces[] = {
                { r->pcm + offset, count },
                { r->pcm, (uint32_t)pending - count },
            };
            written = writev(STDOUT_FILENO, pieces, 2);
            /* A full small write must be atomic. If the pipe only has
               room for the first span, still let that audio through. */
            if (written < 0 && errno == EAGAIN)
                written = write(STDOUT_FILENO, pieces[0].iov_base, count);
        } else {
            written = write(STDOUT_FILENO, r->pcm + offset, count);
        }
        if (written > 0) {
            spa_ringbuffer_read_update(&r->pending, index + written);
            continue;
        }
        if (written < 0 && errno == EINTR) continue;
        if (written < 0 && errno == EAGAIN) {
            watch_output(r, true);
            return;
        }
        r->error = 1;
        pw_main_loop_quit(r->main_loop);
        return;
    }
    watch_output(r, false);
    // Keep the request set across EAGAIN. After draining, check again for
    // samples published while the capture thread still saw a pending request.
    atomic_exchange_explicit(&r->flush_requested, false, memory_order_acq_rel);
    if (spa_ringbuffer_get_read_index(&r->pending, &index) > 0) request_flush(r);
}

static void on_pcm_ready(void *userdata, uint64_t count)
{
    struct recorder *r = userdata;
    (void)count;
    if (!r->waiting_for_output) flush_output(r);
}

static void on_writable(void *userdata, int fd, uint32_t mask)
{
    struct recorder *r = userdata;
    (void)fd;
    if (mask & (SPA_IO_HUP | SPA_IO_ERR)) {
        r->error = 1;
        pw_main_loop_quit(r->main_loop);
    } else {
        flush_output(r);
    }
}

static void stop(void *userdata, int signal_no)
{
    struct recorder *r = userdata;
    (void)signal_no;
    pw_main_loop_quit(r->main_loop);
}

static void stream_state(void *userdata, enum pw_stream_state old,
                         enum pw_stream_state state, const char *error)
{
    struct recorder *r = userdata;
    if (!r->stopping && (state == PW_STREAM_STATE_ERROR ||
        (old != PW_STREAM_STATE_UNCONNECTED && state == PW_STREAM_STATE_UNCONNECTED))) {
        fprintf(stderr, "PipeWire capture stopped: %s\n", error ? error : "disconnected");
        r->error = 1;
        pw_main_loop_quit(r->main_loop);
    }
}

int main(int argc, char **argv)
{
    if (argc != 3) {
        fprintf(stderr, "Usage: %s node-name description\n", argv[0]);
        return 2;
    }
    const int out_flags = fcntl(STDOUT_FILENO, F_GETFL);
    if (out_flags < 0 || fcntl(STDOUT_FILENO, F_SETFL, out_flags | O_NONBLOCK) < 0) {
        perror("configure PCM output");
        return 2;
    }
    signal(SIGPIPE, SIG_IGN);
    pw_init(NULL, NULL);
    struct recorder r = { 0 };
    spa_ringbuffer_init(&r.pending);
    r.main_loop = pw_main_loop_new(NULL);
    if (!r.main_loop) return 2;
    r.loop = pw_main_loop_get_loop(r.main_loop);
    r.ready = pw_loop_add_event(r.loop, on_pcm_ready, &r);
    r.output = pw_loop_add_io(r.loop, STDOUT_FILENO, 0, false, on_writable, &r);
    if (!r.ready || !r.output || !pw_loop_add_signal(r.loop, SIGINT, stop, &r) ||
        !pw_loop_add_signal(r.loop, SIGTERM, stop, &r)) {
        fprintf(stderr, "Could not register the PipeWire capture loop\n");
        return 2;
    }
    struct pw_properties *props = pw_properties_new(
        PW_KEY_MEDIA_CLASS, "Audio/Sink",
        PW_KEY_MEDIA_TYPE, "Audio",
        PW_KEY_NODE_NAME, argv[1],
        PW_KEY_NODE_DESCRIPTION, argv[2],
        PW_KEY_NODE_LATENCY, "960/48000",
        PW_KEY_NODE_WANT_DRIVER, "false",
        PW_KEY_PRIORITY_SESSION, "1",
        NULL);
    if (!props) return 2;
    static const struct pw_stream_events events = {
        PW_VERSION_STREAM_EVENTS, .process = capture, .state_changed = stream_state,
    };
    r.stream = pw_stream_new_simple(r.loop, "UScreen speaker capture", props, &events, &r);
    if (!r.stream) return 2;
    uint8_t storage[1024];
    struct spa_pod_builder builder = SPA_POD_BUILDER_INIT(storage, sizeof(storage));
    struct spa_audio_info_raw info = SPA_AUDIO_INFO_RAW_INIT(
        .format = SPA_AUDIO_FORMAT_S16_LE,
        .rate = 48000,
        .channels = 2,
        .position = { SPA_AUDIO_CHANNEL_FL, SPA_AUDIO_CHANNEL_FR });
    const struct spa_pod *format = spa_format_audio_raw_build(&builder, SPA_PARAM_EnumFormat, &info);
    const enum pw_stream_flags flags = PW_STREAM_FLAG_MAP_BUFFERS | PW_STREAM_FLAG_RT_PROCESS;
    const int rc = pw_stream_connect(r.stream, PW_DIRECTION_INPUT, PW_ID_ANY, flags, &format, 1);
    if (rc < 0) {
        fprintf(stderr, "Could not start PipeWire capture: %s\n", strerror(-rc));
        return 2;
    }
    if (!r.error) pw_main_loop_run(r.main_loop);
    r.stopping = true;
    pw_stream_destroy(r.stream);
    pw_main_loop_destroy(r.main_loop);
    const unsigned int overruns = atomic_load_explicit(&r.overruns, memory_order_relaxed);
    if (overruns) fprintf(stderr, "UScreen speaker capture overran %u PCM buffers\n", overruns);
    return r.error;
}
