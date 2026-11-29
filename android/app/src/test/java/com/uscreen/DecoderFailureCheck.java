package com.uscreen;

import android.media.MediaCodec;
import android.media.MediaFormat;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.Socket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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

    private static final class CountingSocket extends Socket {
        int closes;
        @Override public synchronized void close() throws java.io.IOException {
            closes++;
            super.close();
        }
    }

    private static CountingSocket bind(VideoReceiver r, MediaCodec codec) throws Exception {
        CountingSocket s = new CountingSocket();
        field("mediaCodec").set(r, codec);
        field("socket").set(r, s);
        field("codecAlive").set(r, true);
        field("isRunning").set(r, true);
        ((AtomicBoolean)field("surfaceReady").get(r)).set(true);
        return s;
    }

    private static void fatal(boolean stale, boolean stopping) throws Exception {
        VideoReceiver r = new VideoReceiver();
        MediaCodec old = MediaCodec.createDecoderByType("video/avc");
        MediaCodec current = stale ? MediaCodec.createDecoderByType("video/avc") : old;
        try (CountingSocket socket = bind(r, current)) {
            if (stopping) r.stop();
            int before = socket.closes;
            // Dequeuing from a codec which was never started raises a real error.
            method("startOutputThread", MediaCodec.class).invoke(r, old);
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
        VideoReceiver r = new VideoReceiver();
        Method feed = method("feedDecoder", MediaCodec.class, byte[].class, int.class,
                int.class, boolean.class, long.class);
        Method queued = method("frameQueued", MediaCodec.class);
        Method fail = method("failCodec", MediaCodec.class, String.class, Exception.class);
        MediaCodec old = MediaCodec.createByCodecName("c2.android.avc.decoder");
        MediaCodec next = MediaCodec.createByCodecName("c2.android.avc.decoder");
        try (CountingSocket first = bind(r, old)) {
            old.configure(MediaFormat.createVideoFormat("video/avc", 320, 240), null, null, 0);
            old.start();
            // Hold every actual input buffer. feedDecoder must hit its own deadline.
            while (old.dequeueInputBuffer(20_000) >= 0) {}
            field("softwareAvc").setBoolean(r, true);
            long waitStarted = System.nanoTime();
            feed.invoke(r, old, new byte[4], 0, 4, false, 10000L);
            check(System.nanoTime() - waitStarted >= 1_500_000_000L, "software buffer deadline cut short");
            check(first.closes == 1 && field("decoderTier").getInt(r) == 0, "first soft stall");
            check(field("mediaCodec").get(r) == old, "watchdog released the codec");
            try (CountingSocket second = bind(r, next)) {
                fail.invoke(r, old, "late", new IllegalStateException());
                check(second.closes == 0, "stale failure closed replacement socket");
                ((AtomicInteger)field("queuedSinceOutput").get(r)).set(3);
                field("firstQueuedNanos").setLong(r, System.nanoTime() - 2_000_000_000L);
                field("softwareStartupWatchNanos").set(r, 0L);
                queued.invoke(r, next);
                check(second.closes == 0, "network delay before the fourth C2 picture counted as a stall");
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
                check(!(Boolean)method("renderOutput", MediaCodec.class, int.class).invoke(r, next, 0),
                        "late output touched the destroyed Surface");
                fail.invoke(r, next, "surface teardown", new IllegalStateException());
                check(destroyed.closes == 1 && field("decoderTier").getInt(r) == 1, "destroyed surface");
            }
        } finally {
            old.release();
            next.release();
        }
    }

    private static void retryAfterHealthyOutput() throws Exception {
        VideoReceiver r = new VideoReceiver();
        Method finish = method("finishAttempt");
        Method fail = method("failCodec", MediaCodec.class, String.class, Exception.class);
        MediaCodec codec = MediaCodec.createByCodecName("c2.android.avc.decoder");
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

    public static void main(String[] args) {
        try {
            fatal(false, false);
            fatal(true, false);
            fatal(false, true);
            stalls();
            retryAfterHealthyOutput();
            System.out.println("PASS: input/output stalls, concurrent, fatal, stale, stop and surface teardown");
        } catch (Throwable failure) {
            failure.printStackTrace();
            System.exit(1);
        }
    }
}
