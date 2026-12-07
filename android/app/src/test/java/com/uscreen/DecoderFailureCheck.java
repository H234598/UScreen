package com.uscreen;

import android.graphics.ImageFormat;
import android.media.MediaCodec;
import android.media.MediaCodecInfo;
import android.media.MediaCodecList;
import android.media.MediaFormat;
import android.media.ImageReader;
import android.view.Surface;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import kotlinx.coroutines.flow.MutableStateFlow;

/** Exercise the receiver's real codec, watchdog and lifecycle paths on Android. */
public final class DecoderFailureCheck {
    private static Field field(String name) throws Exception {
        Field f = VideoReceiver.class.getDeclaredField(name);
        f.setAccessible(true);
        return f;
    }

    private static Method method(String name, Class<?>... args) throws Exception {
        Method m = VideoReceiver.class.getDeclaredMethod(name, args);
        m.setAccessible(true);
        return m;
    }

    private static void check(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }

    private static Surface testSurface;

    /** Use only Android's software AVC decoders; hardware fallback varies by device. */
    private static MediaCodec softwareAvcDecoder() throws Exception {
        return softwareAvcCodec(false);
    }

    private static MediaCodec softwareAvcCodec(boolean encoder) throws Exception {
        String suffix = encoder ? "encoder" : "decoder";
        String[] preferred = {"c2.android.avc." + suffix, "OMX.google.h264." + suffix};
        MediaCodecInfo[] codecs = new MediaCodecList(MediaCodecList.REGULAR_CODECS).getCodecInfos();
        Exception firstFailure = null;
        for (String name : preferred) {
            for (MediaCodecInfo info : codecs) {
                if (info.isEncoder() != encoder || !name.equals(info.getName())) continue;
                boolean supportsAvc = false;
                for (String type : info.getSupportedTypes()) {
                    if ("video/avc".equalsIgnoreCase(type)) {
                        supportsAvc = true;
                        break;
                    }
                }
                if (!supportsAvc) continue;
                try {
                    System.out.println("software_avc_" + suffix + "=" + name);
                    return MediaCodec.createByCodecName(name);
                } catch (Exception e) {
                    if (firstFailure == null) firstFailure = e;
                }
            }
        }
        IllegalStateException unavailable = new IllegalStateException(
                "No available C2/OMX Google software AVC " + suffix);
        if (firstFailure != null) unavailable.initCause(firstFailure);
        throw unavailable;
    }

    private static final class CountingSocket extends Socket {
        volatile int closes;
        @Override public synchronized void close() throws java.io.IOException {
            closes++;
            super.close();
        }
    }

    @SuppressWarnings("unchecked")
    private static CountingSocket bind(VideoReceiver r, MediaCodec codec) throws Exception {
        CountingSocket s = new CountingSocket();
        field("mediaCodec").set(r, codec);
        field("socket").set(r, s);
        field("codecAlive").set(r, true);
        field("isRunning").set(r, true);
        Class<?> surfaceHolder = Class.forName(VideoReceiver.class.getName() + "$VideoSurface");
        Constructor<?> holder = surfaceHolder.getDeclaredConstructor(Surface.class, VideoSurfaceSize.class);
        holder.setAccessible(true);
        ((MutableStateFlow<Object>)field("pendingSurface").get(r))
                .setValue(holder.newInstance(testSurface, new VideoSurfaceSize(320, 240)));
        return s;
    }

    private static void fatal(boolean stale, boolean stopping) throws Exception {
        VideoReceiver r = new VideoReceiver();
        MediaCodec old = softwareAvcDecoder();
        MediaCodec current = stale ? softwareAvcDecoder() : old;
        try (CountingSocket socket = bind(r, current)) {
            if (stopping) r.stop();
            int before = socket.closes;
            // Dequeuing from a codec which was never started raises a real error.
            method("startOutputThread", MediaCodec.class, FrameTimings.class, boolean.class)
                    .invoke(r, old, new FrameTimings(), false);
            Thread thread = (Thread) field("outputThread").get(r);
            thread.join(3000);
            check(!thread.isAlive(), "render thread did not terminate");
            check(socket.closes == before + (!stale && !stopping ? 1 : 0), "wrong socket closed");
            check(field("mediaCodec").get(r) == current, "render thread took ownership of teardown");
            check(field("decoderTier").getInt(r) == (!stale && !stopping ? 1 : 0), "fatal tier");
        } finally {
            old.release();
            if (current != old) current.release();
        }
    }

    private static void stalls() throws Exception {
        // Use the advertised platform software decoder for reproducible input
        // exhaustion; the queued counters below model receiver watchdog state.
        VideoReceiver r = new VideoReceiver();
        Method feed = method("feedDecoder", MediaCodec.class, byte[].class, int.class,
                int.class, boolean.class, long.class);
        Method queued = method("frameQueued", MediaCodec.class);
        Method fail = method("failCodec", MediaCodec.class, String.class, Exception.class);
        MediaCodec old = softwareAvcDecoder();
        MediaCodec next = softwareAvcDecoder();
        try (CountingSocket first = bind(r, old)) {
            old.configure(MediaFormat.createVideoFormat("video/avc", 320, 240), null, null, 0);
            old.start();
            // Hold every actual input buffer. feedDecoder must hit its own deadline.
            while (old.dequeueInputBuffer(20_000) >= 0) {}
            field("softwareAvc").setBoolean(r, true);
            long waitStarted = System.nanoTime();
            check(Boolean.FALSE.equals(feed.invoke(r, old, new byte[4], 0, 4, false, 10000L)),
                    "an exhausted decoder must report that the access unit was never queued");
            check(System.nanoTime() - waitStarted >= 1_500_000_000L, "software buffer deadline cut short");
            check(first.closes == 1 && field("decoderTier").getInt(r) == 0, "first soft stall");
            check(field("mediaCodec").get(r) == old, "watchdog released the codec");
            try (CountingSocket second = bind(r, next)) {
                fail.invoke(r, old, "late", new IllegalStateException());
                check(Boolean.FALSE.equals(feed.invoke(r, old, new byte[4], 0, 4, false, 10000L)),
                        "an obsolete decoder must not report a successfully queued access unit");
                check(second.closes == 0, "stale failure closed replacement socket");
                ((AtomicInteger)field("queuedSinceOutput").get(r)).set(3);
                field("firstQueuedNanos").setLong(r, System.nanoTime() - 2_000_000_000L);
                field("softwareStartupWatchNanos").set(r, 0L);
                queued.invoke(r, next);
                check(second.closes == 0, "network delay before the fourth queued picture counted as a stall");
                field("softwareStartupWatchNanos").set(r, System.nanoTime() - 2_000_000_000L);
                queued.invoke(r, next);
                check(second.closes == 1 && field("decoderTier").getInt(r) == 1, "second soft stall");
            }
            try (CountingSocket third = bind(r, next)) {
                CountDownLatch start = new CountDownLatch(1);
                AtomicReference<Throwable> error = new AtomicReference<>();
                Runnable notify = () -> {
                    try { start.await(); fail.invoke(r, next, "concurrent stall", null); }
                    catch (Throwable t) { error.set(t); }
                };
                Thread a = new Thread(notify), b = new Thread(notify);
                a.start(); b.start(); start.countDown(); a.join(); b.join();
                check(error.get() == null && third.closes == 1 && field("outputStalls").getInt(r) == 1,
                        "concurrent reports counted twice");
            }
            try (CountingSocket destroyed = bind(r, next)) {
                r.onSurfaceDestroyed();
                check(!(Boolean)method("renderOutput", MediaCodec.class, int.class, int.class, int.class,
                        FrameTimings.class, boolean.class)
                                .invoke(r, next, 0, 1, 0, new FrameTimings(), false),
                        "late output touched the destroyed Surface");
                fail.invoke(r, next, "surface teardown", new IllegalStateException());
                check(destroyed.closes == 1 && field("decoderTier").getInt(r) == 1, "destroyed surface");
            }
        } finally {
            old.release();
            next.release();
        }
    }

    private static void outputStallInterruptsQuietRead(boolean ageFirstQueued) throws Exception {
        VideoReceiver r = new VideoReceiver();
        MediaCodec codec = softwareAvcDecoder();
        Method queued = method("frameQueued", MediaCodec.class);
        try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                CountingSocket socket = bind(r, codec)) {
            socket.connect(server.getLocalSocketAddress());
            socket.setSoTimeout(3_000);
            try (Socket peer = server.accept()) {
                codec.configure(MediaFormat.createVideoFormat("video/avc", 320, 240), null, null, 0);
                codec.start();
                // Seed watchdog state directly; no input is fed, so this
                // exercises receiver policy, not hardware-decoder behavior.
                field("softwareStartupWatchNanos").set(r, 0L);
                for (int i = 0; i < 3; i++) queued.invoke(r, codec);
                if (ageFirstQueued) {
                    field("firstQueuedNanos").setLong(r, System.nanoTime() - 2_000_000_000L);
                }
                method("startOutputThread", MediaCodec.class, FrameTimings.class, boolean.class)
                        .invoke(r, codec, new FrameTimings(), false);
                Thread.sleep(80);
                check(socket.closes == 0, "watchdog fired before the fourth C2 picture");

                long started = System.nanoTime();
                queued.invoke(r, codec);
                try {
                    socket.getInputStream().read();
                    throw new AssertionError("expected the watchdog to interrupt the quiet read");
                } catch (SocketTimeoutException e) {
                    throw new AssertionError("quiet read reached socket timeout before decoder recovery", e);
                } catch (java.net.SocketException expected) {
                    long elapsed = System.nanoTime() - started;
                    check(socket.closes == 1, "the decoder must close the blocked socket once");
                    check(elapsed >= 1_500_000_000L, "the fourth C2 picture was not given time");
                    System.out.println("quiet_read_interrupted_ms=" + elapsed / 1_000_000L);
                }
                check(field("mediaCodec").get(r) == codec, "watchdog took ownership of decoder teardown");
            }
        } finally {
            r.stop();
            Thread thread = (Thread) field("outputThread").get(r);
            if (thread != null) {
                thread.join(3_000);
                check(!thread.isAlive(), "render thread did not terminate");
            }
            codec.release();
        }
    }

    private static void codecConfigDoesNotCountAsPictureOutput() throws Exception {
        VideoReceiver r = new VideoReceiver();
        MediaCodec codec = softwareAvcCodec(true);
        Method render = method("renderOutput", MediaCodec.class, int.class, int.class, int.class,
                FrameTimings.class, boolean.class);
        try (CountingSocket socket = bind(r, codec)) {
            // A software encoder reliably supplies an actual codec-config buffer.
            // Exercise the receiver's handling of that output flag and buffer index.
            MediaFormat format = MediaFormat.createVideoFormat("video/avc", 320, 240);
            int colorFormat = MediaCodecInfo.CodecCapabilities.COLOR_FormatYUV420Flexible;
            for (int supported : codec.getCodecInfo().getCapabilitiesForType("video/avc").colorFormats) {
                if (supported == MediaCodecInfo.CodecCapabilities.COLOR_FormatYUV420Planar) {
                    colorFormat = supported;
                    break;
                }
            }
            format.setInteger(MediaFormat.KEY_COLOR_FORMAT, colorFormat);
            format.setInteger(MediaFormat.KEY_FRAME_RATE, 30);
            format.setInteger(MediaFormat.KEY_BIT_RATE, 180_000);
            format.setInteger(MediaFormat.KEY_I_FRAME_INTERVAL, 1);
            codec.configure(format, null, null, MediaCodec.CONFIGURE_FLAG_ENCODE);
            codec.start();
            AtomicInteger queued = (AtomicInteger)field("queuedSinceOutput").get(r);
            AtomicInteger rendered = (AtomicInteger)field("frameCounter").get(r);
            FrameTimings timings = new FrameTimings();
            long watchdogStart = System.nanoTime();
            queued.set(4);
            field("softwareStartupWatchNanos").set(r, watchdogStart);
            field("outputsSinceStall").setInt(r, 29);
            field("outputStalls").setInt(r, 1);
            MediaCodec.BufferInfo info = new MediaCodec.BufferInfo();
            byte[] raw = new byte[320 * 240 * 3 / 2];
            boolean sawConfig = false;
            int supplied = 0;
            long deadline = System.nanoTime() + 3_000_000_000L;
            while (System.nanoTime() < deadline) {
                if (supplied < 4) {
                    int input = codec.dequeueInputBuffer(20_000);
                    if (input >= 0) {
                        ByteBuffer buffer = codec.getInputBuffer(input);
                        buffer.clear();
                        buffer.put(raw);
                        codec.queueInputBuffer(input, 0, raw.length, ++supplied * 10_000L, 0);
                    }
                }
                int output = codec.dequeueOutputBuffer(info, 20_000);
                if (output < 0) continue;
                boolean config = (info.flags & MediaCodec.BUFFER_FLAG_CODEC_CONFIG) != 0;
                check(config || sawConfig, "software AVC encoder did not output a separate configuration");
                check((Boolean)render.invoke(r, codec, output, 1, info.flags, timings, false),
                        "receiver stopped while releasing an output buffer");
                if (config) {
                    check(queued.get() == 4 && rendered.get() == 0
                                    && field("outputsSinceStall").getInt(r) == 29
                                    && field("outputStalls").getInt(r) == 1
                                    && Long.valueOf(watchdogStart).equals(field("softwareStartupWatchNanos").get(r)),
                            "codec configuration counted as picture progress");
                    sawConfig = true;
                } else {
                    check(queued.get() == 0 && rendered.get() == 1
                                    && field("outputsSinceStall").getInt(r) == 30
                                    && field("outputStalls").getInt(r) == 0
                                    && field("softwareStartupWatchNanos").get(r) == null && socket.closes == 0,
                            "a real picture must clear the watchdog state and count towards recovery");
                    return;
                }
            }
            throw new AssertionError("timed out obtaining configuration and picture buffers");
        } finally {
            codec.release();
        }
    }

    private static void retryAfterHealthyOutput() throws Exception {
        VideoReceiver r = new VideoReceiver();
        Method finish = method("finishAttempt");
        Method fail = method("failCodec", MediaCodec.class, String.class, Exception.class);
        MediaCodec codec = softwareAvcDecoder();
        try {
            for (int frames : new int[]{0, 29, 30}) {
                try (CountingSocket socket = bind(r, codec)) {
                    field("outputsSinceStall").setInt(r, frames);
                    fail.invoke(r, codec, "test stall", null);
                    check(socket.closes == 1, "decoder failure must close its socket");
                    check((Boolean) finish.invoke(r) == (frames == 30),
                            "immediate retry requires 30 outputs from the failing decoder");
                    check(!(Boolean) finish.invoke(r), "retry must be consumed once");
                }
            }

            try (CountingSocket socket = bind(r, codec)) {
                field("outputsSinceStall").setInt(r, 30);
                check(!(Boolean) finish.invoke(r), "a transport failure retains the usual delay");
            }

            try (CountingSocket socket = bind(r, codec)) {
                field("outputsSinceStall").setInt(r, 30);
                fail.invoke(r, codec, "test stall", null);
                r.onSurfaceDestroyed();
                check(!(Boolean) finish.invoke(r), "a destroyed Surface cancels immediate retry");
            }
        } finally {
            codec.release();
        }
    }

    private static void startupDeadline() throws Exception {
        VideoReceiver r = new VideoReceiver();
        Method read = method("readExact", Socket.class, InputStream.class,
                byte[].class, int.class, Long.class);
        byte[] bytes = new byte[4];
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             Socket client = new Socket(listener.getInetAddress(), listener.getLocalPort());
             Socket peer = listener.accept()) {
            client.setSoTimeout(2000);
            // The first byte arrives immediately. No remaining byte can arrive
            // before the startup budget. A per-read timeout alone accepts it.
            peer.getOutputStream().write(1);
            CountDownLatch go = new CountDownLatch(1);
            AtomicReference<Throwable> writerFailure = new AtomicReference<>();
            Thread sender = new Thread(() -> {
                try {
                    go.await();
                    Thread.sleep(350);
                    peer.getOutputStream().write(new byte[]{2, 3, 4});
                } catch (Throwable t) {
                    writerFailure.set(t);
                }
            });
            sender.start();
            try {
                long deadline = System.nanoTime() + 160_000_000L;
                go.countDown();
                try {
                    read.invoke(r, client, client.getInputStream(), bytes, bytes.length, deadline);
                    throw new AssertionError("partial packet extended the startup deadline");
                } catch (InvocationTargetException e) {
                    check(e.getCause() instanceof SocketTimeoutException, "unexpected read failure");
                }
            } finally {
                sender.join(2000);
                check(!sender.isAlive() && writerFailure.get() == null, "peer did not finish");
            }

            InputStream buffered = new ByteArrayInputStream(new byte[]{9});
            try {
                read.invoke(r, client, buffered, bytes, 1, System.nanoTime() - 1L);
                throw new AssertionError("buffered data extended an expired startup deadline");
            } catch (InvocationTargetException e) {
                check(e.getCause() instanceof SocketTimeoutException, "expired deadline should time out");
            }
            check(buffered.available() == 1, "expired startup consumed the next byte");

            // With no startup deadline the ordinary read path still receives
            // the complete remaining data.
            client.setSoTimeout(2000);
            read.invoke(r, client, client.getInputStream(), bytes, 3, null);
            check(bytes[0] == 2 && bytes[1] == 3 && bytes[2] == 4, "ordinary read lost bytes");
        }
    }

    public static void main(String[] args) {
        try {
            startupDeadline();
            if (args.length > 0 && args[0].equals("startup")) {
                System.out.println("PASS: startup read deadline");
                return;
            }
            ImageReader reader = ImageReader.newInstance(320, 240, ImageFormat.YUV_420_888, 1);
            testSurface = reader.getSurface();
                if (args.length > 0 && args[0].equals("codec-config-output")) {
                    codecConfigDoesNotCountAsPictureOutput();
                    System.out.println("PASS: codec configuration leaves the picture watchdog armed");
                    return;
                }
            try {
                if (args.length > 0 && args[0].equals("quiet-output")) {
                    outputStallInterruptsQuietRead(true);
                    System.out.println("PASS: output watchdog interrupts a quiet socket");
                    return;
                }
                if (args.length > 0 && args[0].equals("quiet-output-fresh")) {
                    outputStallInterruptsQuietRead(false);
                    System.out.println("PASS: output watchdog interrupts a quiet socket with a fresh queue age");
                    return;
                }
                fatal(false, false);
                fatal(true, false);
                fatal(false, true);
                stalls();
                outputStallInterruptsQuietRead(true);
                retryAfterHealthyOutput();
            } finally {
                reader.close();
            }
            System.out.println("PASS: input/output stalls, concurrent, fatal, stale, stop and surface teardown");
        } catch (Throwable failure) {
            failure.printStackTrace();
            System.exit(1);
        }
    }
}
