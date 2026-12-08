//! In-process AVC and VAAPI HEVC Main encoding through libavcodec.
//!
//! The default path pipes raw NV12 into an `ffmpeg` child process. That works,
//! but ffmpeg reads its input in ~32KB chunks (its `-blocksize` option applies
//! to output only), so an 8.2MB frame costs roughly 250 read syscalls — about
//! 12,500 a second at 50fps, which is the likeliest source of the ~337% CPU the
//! encoder process burns under load.
//!
//! Encoding here removes that process boundary, and with it the ability to ask
//! for a keyframe on demand stops being impossible: the CLI has no way to force
//! one mid-stream, which is why a client reconnecting to an idle screen can wait
//! seconds for a picture.
//!
//! Built only with the `inproc-encoder` feature; see host/Cargo.toml for why.

use crate::capture::{Codec, H264AnnexBPacketizer, VideoPacket, VideoPacketList, CAPTURE_FIFO_ROWS_SUFFIX};
use anyhow::{Context, Result};
use ffmpeg_next::ffi;
use std::{
    ffi::CString,
    os::fd::{AsRawFd, RawFd},
    os::unix::net::UnixStream,
    ptr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

const SETTLED_REPEAT_INTERVAL: Duration = Duration::from_secs(1);

pub struct Encoder {
    inner: ffmpeg_next::encoder::Video,
    frame: ffmpeg_next::frame::Video,
    repeat_surface: Option<ffmpeg_next::frame::Video>,
    packetizer: H264AnnexBPacketizer,
    pts: i64,
    tagged_revision: Option<u64>,
    #[cfg(test)]
    vaapi_uploads: std::cell::Cell<usize>,
}

#[derive(Clone, Copy)]
enum InputFrameMode {
    Full,
    Repeat,
}

fn packetizer_codec_for(id: ffmpeg_next::codec::Id) -> Result<Codec> {
    match id {
        ffmpeg_next::codec::Id::H264 => Ok(Codec::H264),
        ffmpeg_next::codec::Id::HEVC => Ok(Codec::Hevc),
        _ => anyhow::bail!("unsupported codec ID for Annex B packetizer"),
    }
}

impl Encoder {
    /// `name` is an libavcodec encoder name such as `h264_nvenc`.
    pub fn new(
        name: &str,
        width: u32,
        height: u32,
        fps: u32,
        bitrate_kbps: u32,
        quality: u32,
        low_power: bool,
    ) -> Result<Self> {
        ffmpeg_next::init().context("initialise libavcodec")?;

        let name = match name {
            "vaapih264enc" => "h264_vaapi",
            _ => name,
        };
        let vaapi = matches!(name, "hevc_vaapi" | "h264_vaapi");
        let codec = ffmpeg_next::encoder::find_by_name(name)
            .with_context(|| format!("encoder {} not available in this libavcodec", name))?;
        let packetizer_codec = packetizer_codec_for(codec.id())?;
        let hevc = packetizer_codec == Codec::Hevc;

        let mut ctx = ffmpeg_next::codec::context::Context::new_with_codec(codec)
            .encoder()
            .video()
            .context("open video encoder")?;

        ctx.set_width(width);
        ctx.set_height(height);
        ctx.set_format(if vaapi {
            ffmpeg_next::format::Pixel::VAAPI
        } else {
            ffmpeg_next::format::Pixel::NV12
        });
        ctx.set_time_base(ffmpeg_next::Rational(1, fps.max(1) as i32));
        ctx.set_frame_rate(Some(ffmpeg_next::Rational(fps.max(1) as i32, 1)));
        // One second between keyframes. Long, because with an on-demand IDR
        // available there is no reason to spend bits on periodic ones.
        ctx.set_gop(fps.max(1));
        ctx.set_max_b_frames(0);
        ctx.set_bit_rate(0);
        ctx.set_max_bit_rate((bitrate_kbps as usize) * 1000);
        ctx.set_colorspace(ffmpeg_next::color::Space::BT709);
        ctx.set_color_range(ffmpeg_next::color::Range::MPEG);

        let mut opts = ffmpeg_next::Dictionary::new();
        if vaapi {
            if !hevc && bitrate_kbps <= crate::capture::LOW_BITRATE_AVC_KBPS {
                ctx.set_gop(fps.max(1).saturating_mul(2));
            }
            ctx.set_bit_rate((bitrate_kbps as usize) * 1000);
            ctx.set_quality(quality as usize);
            ctx.set_color_primaries(ffmpeg_next::color::Primaries::BT709);
            ctx.set_color_transfer_characteristic(ffmpeg_next::color::TransferCharacteristic::BT709);
            let buffer = i32::try_from(crate::capture::vaapi_buffer_kbits(bitrate_kbps, fps))?
                .checked_mul(1000)
                .context("VAAPI rate buffer is too large")?;
            unsafe {
                let context = ctx.as_mut_ptr();
                (*context).rc_buffer_size = buffer;
                let private = (*context).priv_data;
                anyhow::ensure!(!private.is_null(), "VAAPI options unavailable");
                av_result(ffi::av_opt_set_int(private, c"async_depth".as_ptr(), 1, 0))
                    .context("set VAAPI async depth")?;
                // Use the established IDR interval for each codec.
                av_result(ffi::av_opt_set_int(private, c"idr_interval".as_ptr(), i64::from(hevc), 0))
                    .context("set VAAPI IDR interval")?;
                if hevc {
                    av_result(ffi::av_opt_set(private, c"profile".as_ptr(), c"main".as_ptr(), 0))
                        .context("set VAAPI HEVC Main profile")?;
                    if bitrate_kbps > 40_000 {
                        av_result(ffi::av_opt_set(private, c"tier".as_ptr(), c"high".as_ptr(), 0))
                            .context("set VAAPI HEVC High tier")?;
                    }
                    av_result(ffi::av_opt_set_int(
                        private,
                        c"low_power".as_ptr(),
                        i64::from(low_power),
                        0,
                    ))
                    .context("select the VAAPI HEVC entrypoint")?;
                }
            }
            bind_vaapi_frames(&mut ctx, name, width, height)?;
        } else if name == "libx264" {
            let profile = crate::capture::x264_profile(fps, bitrate_kbps, quality, (width, height));
            ctx.set_gop(profile.gop);
            ctx.set_color_primaries(ffmpeg_next::color::Primaries::BT709);
            ctx.set_color_transfer_characteristic(ffmpeg_next::color::TransferCharacteristic::BT709);
            if let Some(threads) = profile.threads {
                ctx.set_threading(ffmpeg_next::codec::threading::Config::count(threads));
            }
            opts.set("preset", profile.preset);
            opts.set("tune", "zerolatency");
            opts.set("crf", &quality.to_string());
            opts.set("bufsize", &format!("{}k", profile.buffer_kbits));
            opts.set("x264-params", profile.params);
            opts.set("forced-idr", "1");
            if let Some(aq_mode) = profile.aq_mode {
                opts.set("aq-mode", aq_mode);
            }
        } else {
            Self::low_latency_options(name, quality, bitrate_kbps, fps, &mut opts);
        }

        let inner = ctx
            .open_with(opts)
            .with_context(|| format!("configure {}", name))?;

        let mut frame = allocate_nv12_frame(width, height, 32)?;
        frame.set_color_range(ffmpeg_next::color::Range::MPEG);

        Ok(Self {
            inner,
            frame,
            repeat_surface: None,
            packetizer: H264AnnexBPacketizer::new_native(packetizer_codec),
            pts: 0,
            tagged_revision: None,
            #[cfg(test)]
            vaapi_uploads: std::cell::Cell::new(0),
        })
    }

    /// Keep the established options for the other encoders.
    fn low_latency_options(
        name: &str,
        quality: u32,
        bitrate_kbps: u32,
        fps: u32,
        opts: &mut ffmpeg_next::Dictionary,
    ) {
        let bufsize = ((bitrate_kbps / fps.max(1)).max(200) * 1000).to_string();
        if name.contains("nvenc") {
            for (k, v) in [
                ("preset", "p1"),
                ("tune", "ull"),
                ("zerolatency", "1"),
                ("delay", "0"),
                ("rc", "vbr"),
                ("multipass", "0"),
                ("rc-lookahead", "0"),
                ("forced-idr", "1"),
            ] {
                opts.set(k, v);
            }
            opts.set("cq", &quality.to_string());
            opts.set("bufsize", &bufsize);
        } else if name.contains("vaapi") {
            opts.set("rc_mode", "CQP");
            opts.set("qp", &quality.to_string());
            opts.set("async_depth", "1");
        } else {
            opts.set("preset", "ultrafast");
            opts.set("tune", "zerolatency");
            opts.set("crf", &quality.to_string());
        }
    }

    /// Feed one packed NV12 frame and collect whatever access units come out.
    ///
    /// `force_idr` requests an intra picture for a reader that needs to resume.
    pub fn encode(&mut self, nv12: &[u8], force_idr: bool) -> Result<VideoPacketList> {
        load_packed_nv12(&mut self.frame, nv12)?;
        self.encode_loaded_pixels(force_idr, InputFrameMode::Full)
    }

    fn packed_input_frame(&mut self) -> Option<Nv12Input<'_>> {
        let width = self.frame.width() as usize;
        let height = self.frame.height() as usize;
        if (width | height) & 1 != 0 || self.frame.stride(0) != width || self.frame.stride(1) != width {
            return None;
        }
        // Keep the old image while libavcodec still owns a reference. The
        // staging path then replaces it only after a complete input frame.
        if unsafe { ffi::av_frame_is_writable(self.frame.as_mut_ptr()) } == 0 {
            return None;
        }
        Some(Nv12Input::Planes { frame: &mut self.frame, luma_bytes: width * height })
    }

    fn repeat_frame(&mut self, force_idr: bool) -> Result<VideoPacketList> {
        self.encode_loaded_pixels(force_idr, InputFrameMode::Repeat)
    }

    fn encode_loaded_pixels(
        &mut self,
        force_idr: bool,
        frame_mode: InputFrameMode,
    ) -> Result<VideoPacketList> {
        if matches!(frame_mode, InputFrameMode::Full) {
            self.tagged_revision = self.tagged_revision.and_then(|revision| revision.checked_add(1));
        }
        let submitted_pts = self.pts;
        self.frame.set_pts(Some(submitted_pts));
        self.pts += 1;
        if force_idr {
            self.frame.set_kind(ffmpeg_next::picture::Type::I);
        } else {
            self.frame.set_kind(ffmpeg_next::picture::Type::None);
        }

        let is_vaapi = self.inner.format() == ffmpeg_next::format::Pixel::VAAPI;
        let surface = match (is_vaapi, frame_mode) {
            (false, _) => None,
            (true, InputFrameMode::Full) => {
                // Release our prior slot before acquiring; libavcodec refs keep any in-flight use alive.
                self.repeat_surface = None;
                self.repeat_surface = Some(self.upload_vaapi()?);
                self.repeat_surface.as_ref()
            }
            (true, InputFrameMode::Repeat) => {
                let surface = self
                    .repeat_surface
                    .as_mut()
                    .context("VAAPI frame repeat has no retained surface")?;
                surface.set_pts(self.frame.pts());
                surface.set_kind(self.frame.kind());
                Some(&*surface)
            }
        };
        self.inner
            .send_frame(surface.unwrap_or(&self.frame))
            .context("send frame")?;
        self.drain(submitted_pts)
    }

    fn upload_vaapi(&self) -> Result<ffmpeg_next::frame::Video> {
        let mut surface = ffmpeg_next::frame::Video::empty();
        unsafe {
            let output = surface.as_mut_ptr();
            anyhow::ensure!(!output.is_null(), "allocate VAAPI frame");
            let frames = (*self.inner.as_ptr()).hw_frames_ctx;
            anyhow::ensure!(!frames.is_null(), "VAAPI frames context is unavailable");
            // The pool only reuses a surface after all codec references are gone.
            av_result(ffi::av_hwframe_get_buffer(frames, output, 0))
                .context("acquire VAAPI surface")?;
            av_result(ffi::av_hwframe_transfer_data(output, self.frame.as_ptr(), 0))
                .context("upload NV12 to VAAPI surface")?;
            av_result(ffi::av_frame_copy_props(output, self.frame.as_ptr()))
                .context("copy NV12 frame properties to VAAPI surface")?;
        }
        surface.set_kind(self.frame.kind());
        #[cfg(test)]
        self.vaapi_uploads.set(self.vaapi_uploads.get() + 1);
        Ok(surface)
    }

    fn drain(&mut self, submitted_pts: i64) -> Result<VideoPacketList> {
        let mut out = VideoPacketList::new();
        let mut packet = ffmpeg_next::Packet::empty();
        loop {
            match self.inner.receive_packet(&mut packet) {
                Ok(()) => {
                    if let Some(data) = packet.data() {
                        let frames = self.packetizer.push_native_frame(data);
                        // Missing or delayed timestamps cannot identify the retained pixels.
                        let revision = self.tagged_revision.filter(|_| {
                            packet.pts() == Some(submitted_pts) && frames.len() == 1
                        });
                        for mut frame in frames {
                            // A new receiver needs a random-access picture and its parameter sets.
                            frame.is_idr &= frame.codec_config.is_some();
                            frame.raw_revision = revision;
                            out.push(frame);
                        }
                    }
                }
                Err(ffmpeg_next::Error::Other { errno }) if errno == libc::EAGAIN => break,
                Err(ffmpeg_next::Error::Eof) => break,
                Err(error) => return Err(error).context("receive encoded video packet"),
            }
        }
        Ok(out)
    }
}

fn bind_vaapi_frames(
    context: &mut ffmpeg_next::encoder::video::Video,
    name: &str,
    width: u32,
    height: u32,
) -> Result<()> {
    let node =
        CString::new(crate::encoders::vaapi_device(name)).context("invalid VAAPI render node")?;
    let width = i32::try_from(width).context("VAAPI frame width is too large")?;
    let height = i32::try_from(height).context("VAAPI frame height is too large")?;
    unsafe {
        let mut device = ptr::null_mut();
        let result = ffi::av_hwdevice_ctx_create(
            &mut device,
            ffi::AVHWDeviceType::AV_HWDEVICE_TYPE_VAAPI,
            node.as_ptr(),
            ptr::null_mut(),
            0,
        );
        let mut frames = if result >= 0 && !device.is_null() {
            ffi::av_hwframe_ctx_alloc(device)
        } else {
            ptr::null_mut()
        };
        // The frames context owns its own reference to the device.
        ffi::av_buffer_unref(&mut device);
        av_result(result).with_context(|| format!("create VAAPI device {}", node.to_string_lossy()))?;
        anyhow::ensure!(!frames.is_null(), "allocate VAAPI frames context");
        let pool = &mut *(*frames).data.cast::<ffi::AVHWFramesContext>();
        pool.format = ffi::AVPixelFormat::AV_PIX_FMT_VAAPI;
        pool.sw_format = ffi::AVPixelFormat::AV_PIX_FMT_NV12;
        pool.width = width;
        pool.height = height;
        pool.initial_pool_size = 8;
        if let Err(error) = av_result(ffi::av_hwframe_ctx_init(frames)) {
            ffi::av_buffer_unref(&mut frames);
            return Err(error).context("initialize VAAPI surface pool");
        }
        // The codec context now releases this reference, including if opening fails.
        (*context.as_mut_ptr()).hw_frames_ctx = frames;
    }
    Ok(())
}

fn av_result(code: i32) -> std::result::Result<(), ffmpeg_next::Error> {
    if code < 0 {
        Err(ffmpeg_next::Error::from(code))
    } else {
        Ok(())
    }
}

fn allocate_nv12_frame(width: u32, height: u32, alignment: i32) -> Result<ffmpeg_next::frame::Video> {
    let mut frame = ffmpeg_next::frame::Video::empty();
    anyhow::ensure!(!unsafe { frame.as_ptr() }.is_null(), "allocate NV12 frame");
    frame.set_format(ffmpeg_next::format::Pixel::NV12);
    frame.set_width(width);
    frame.set_height(height);
    unsafe { av_result(ffi::av_frame_get_buffer(frame.as_mut_ptr(), alignment)) }
        .context("allocate NV12 planes")?;
    Ok(frame)
}

fn load_packed_nv12(frame: &mut ffmpeg_next::frame::Video, nv12: &[u8]) -> Result<()> {
    let (w, h) = (frame.width() as usize, frame.height() as usize);
    if nv12.len() < w * h * 3 / 2 {
        anyhow::bail!("short NV12 frame: {} bytes for {}x{}", nv12.len(), w, h);
    }

    if unsafe { ffi::av_frame_is_writable(frame.as_mut_ptr()) } == 0 {
        // The encoder can retain the old pixels. Allocate new planes because
        // the complete replacement below supersedes every visible byte.
        let mut next = allocate_nv12_frame(frame.width(), frame.height(), 0)?;
        unsafe { av_result(ffi::av_frame_copy_props(next.as_mut_ptr(), frame.as_ptr())) }
            .context("copy NV12 frame properties")?;
        *frame = next;
    }

    // The helper packs rows tightly. Libavcodec may add padding to either plane.
    let (y_stride, uv_stride) = (frame.stride(0), frame.stride(1));
    copy_plane(frame.data_mut(0), y_stride, &nv12[..w * h], w, h);
    copy_plane(
        frame.data_mut(1),
        uv_stride,
        &nv12[w * h..w * h * 3 / 2],
        w,
        h / 2,
    );
    Ok(())
}

fn copy_plane(dst: &mut [u8], stride: usize, src: &[u8], row_bytes: usize, rows: usize) {
    let bytes = row_bytes * rows;
    if stride == row_bytes && bytes <= dst.len() && bytes <= src.len() {
        dst[..bytes].copy_from_slice(&src[..bytes]);
        return;
    }

    for y in 0..rows {
        let d = y * stride;
        let s = y * row_bytes;
        if d + row_bytes <= dst.len() && s + row_bytes <= src.len() {
            dst[d..d + row_bytes].copy_from_slice(&src[s..s + row_bytes]);
        }
    }
}

fn start_hevc_low_power<T>(
    mut encode_first: impl FnMut(bool) -> Result<(T, VideoPacketList)>,
) -> Result<(T, VideoPacketList)> {
    let preferred = encode_first(true).and_then(|(encoder, packets)| {
        anyhow::ensure!(
            packets.first().is_some_and(|packet| packet.is_idr && packet.codec_config.is_some()),
            "first HEVC picture is not independently decodable"
        );
        Ok((encoder, packets))
    });
    preferred.or_else(|error| {
        tracing::warn!(%error, "Low-power HEVC startup failed, retrying regular VAAPI HEVC");
        encode_first(false)
    })
}

pub(crate) struct EncoderStop {
    stopped: Arc<AtomicBool>,
    signal: Option<Arc<UnixStream>>,
}

pub(crate) struct EncoderWake {
    stopped: Arc<AtomicBool>,
    signal: Option<UnixStream>,
}

impl EncoderStop {
    pub(crate) fn channel() -> (Self, EncoderWake) {
        let pair = UnixStream::pair().and_then(|(tx, rx)| {
            tx.set_nonblocking(true)?;
            rx.set_nonblocking(true)?;
            Ok((tx, rx))
        });
        let (tx, rx) = match pair {
            Ok((tx, rx)) => (Some(Arc::new(tx)), Some(rx)),
            Err(error) => {
                tracing::warn!(%error, "Using timed native encoder waits");
                (None, None)
            }
        };
        let stopped = Arc::new(AtomicBool::new(false));
        (Self { stopped: stopped.clone(), signal: tx }, EncoderWake { stopped, signal: rx })
    }

    pub(crate) fn keyframe_signal(&self) -> Option<Arc<UnixStream>> {
        self.signal.clone()
    }
}

impl Drop for EncoderStop {
    fn drop(&mut self) {
        // Wake the reader even when its generation still holds the sender.
        self.stopped.store(true, Ordering::Release);
        if let Some(signal) = &self.signal {
            let _ = signal.shutdown(std::net::Shutdown::Both);
        }
    }
}

impl EncoderWake {
    fn wait_readable(&self, fifo: RawFd, after_eof: bool) -> std::io::Result<()> {
        let signal_ready = wait_fifo_readable(fifo, self.signal.as_ref().map(AsRawFd::as_raw_fd), after_eof)?;
        if signal_ready {
            if let Some(mut signal) = self.signal.as_ref() {
                let _ = std::io::Read::read(&mut signal, &mut [0; 64]);
            }
        }
        Ok(())
    }
}

/// Read whole NV12 frames from the helper's FIFO, encode them, and publish the
/// access units. Replaces spawning ffmpeg and parsing Annex B out of its stdout.
///
/// Reads a frame at a time rather than in the ~32KB chunks ffmpeg's I/O layer
/// uses, which is most of the point: at 8.2MB a frame that is the difference
/// between four syscalls and two hundred and fifty.
pub fn run(
    fifo_path: &str,
    encoder_name: &str,
    width: u32,
    height: u32,
    fps: u32,
    bitrate_kbps: u32,
    quality: u32,
    ten_bit: bool,
    tx: tokio::sync::broadcast::Sender<crate::capture::VideoPacket>,
    sessions: &crate::stream::VideoSessions,
    generation: u64,
    idr_wanted: Arc<AtomicBool>,
    wake: EncoderWake,
    latency: crate::latency::LatencyTracker,
    repeat_records: bool,
) -> Result<()> {
    let open = |low_power| -> Result<Encoder> {
        let mut encoder = Encoder::new(encoder_name, width, height, fps, bitrate_kbps, quality, low_power)?;
        encoder.tagged_revision = repeat_records.then_some(0);
        Ok(encoder)
    };
    let try_low_power = encoder_name == "hevc_vaapi" && fps >= 120 && !ten_bit;
    let mut enc = if try_low_power { None } else { Some(open(false)?) };
    let frame_size = (width as usize) * (height as usize) * 3 / 2;

    // Opened non-blocking on purpose. A plain open() on a FIFO blocks until a
    // writer appears, and with no tablet attached the display stays off and the
    // helper never writes — the task would sit in that open() ignoring the stop
    // flag until the process exited. Reads below wait for the writer or the
    // stop signal without a periodic wakeup.
    use std::os::unix::fs::OpenOptionsExt;
    let mut fifo = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(fifo_path)
        .with_context(|| format!("open {} for reading", fifo_path))?;
    let fifo_fd = fifo.as_raw_fd();
    tracing::info!(
        "In-process encoder running: {} at {}x{}",
        encoder_name,
        width,
        height
    );

    let mut staging = Vec::new();
    let mut delta = (repeat_records && fifo_path.ends_with(CAPTURE_FIFO_ROWS_SUFFIX))
        .then(|| Nv12Delta::new(width as usize, height as usize));
    let mut have_complete_frame = false;
    let mut allow_idle_idr = true;
    let settled = repeat_records.then(|| sessions.settled_pictures());
    let mut last_submission = Instant::now();
    let stop = &wake.stopped;
    let mut wait_readable = |after_eof| wake.wait_readable(fifo_fd, after_eof);
    while !stop.load(Ordering::Acquire) {
        let idle_idr = allow_idle_idr.then_some(idr_wanted.as_ref());
        let mut direct = false;
        let input = {
            let encoder = enc.as_mut();
            let staging = &mut staging;
            let direct = &mut direct;
            let full_frame = move || {
                let input = encoder.and_then(Encoder::packed_input_frame).unwrap_or_else(|| {
                    staging.resize(frame_size, 0);
                    Nv12Input::Packed(staging)
                });
                *direct = matches!(input, Nv12Input::Planes { .. });
                input
            };
            if repeat_records {
                read_tagged_nv12_frame(
                    &mut fifo, full_frame, &mut have_complete_frame, stop, &mut wait_readable, idle_idr, delta.as_mut(),
                )
            } else {
                read_raw_nv12_frame(
                    &mut fifo, &mut full_frame(), &mut have_complete_frame, stop, &mut wait_readable, idle_idr,
                )
            }
        };
        let frame_kind = match input {
            Ok(frame @ (FrameRead::Full | FrameRead::Delta | FrameRead::Repeat | FrameRead::RequestedIdr)) => frame,
            Ok(FrameRead::Ended | FrameRead::Stopped) => break,
            Err(e) => return Err(e).context("read frame from capture FIFO"),
        };
        let requested_idr = frame_kind == FrameRead::RequestedIdr;
        // At most one extra IDR between capture records, even with repeated joins.
        allow_idle_idr = !requested_idr;
        let force = requested_idr || idr_wanted.swap(false, Ordering::Relaxed);
        if frame_kind == FrameRead::Repeat && !force && last_submission.elapsed() < SETTLED_REPEAT_INTERVAL
            && settled.as_ref().and_then(|state| *state.borrow()).is_some_and(|picture| {
                picture.covers(generation, enc.as_ref().and_then(|encoder| encoder.tagged_revision))
            })
        {
            continue;
        }
        last_submission = Instant::now();
        let packets = if let Some(encoder) = &mut enc {
            if frame_kind == FrameRead::Delta {
                delta.as_ref().context("missing capture rows")?.update_frame(&mut encoder.frame)?;
                encoder.encode_loaded_pixels(force, InputFrameMode::Full)?
            } else if frame_kind != FrameRead::Full {
                // Repeat retains the prior full pixels in the AVFrame; refresh only timing/kind.
                encoder.repeat_frame(force)?
            } else if direct {
                encoder.encode_loaded_pixels(force, InputFrameMode::Full)?
            } else {
                encoder.encode(&staging, force)?
            }
        } else {
            // Qualify the exact mode with the first real frame before publishing any output.
            let (encoder, packets) = start_hevc_low_power(|low_power| {
                let mut encoder = open(low_power)?;
                let packets = encoder.encode(&staging, true)?;
                Ok((encoder, packets))
            })?;
            enc = Some(encoder);
            packets
        };
        for mut packet in packets {
            if tx.receiver_count() > 0 {
                packet.seq = latency.video_sequence();
                packet.generation = generation;
                sessions.publish_replay_packet(&tx, packet);
            }
        }
        latency.maybe_report();
    }
    Ok(())
}

enum Nv12Input<'a> {
    Packed(&'a mut [u8]),
    Planes { frame: &'a mut ffmpeg_next::frame::Video, luma_bytes: usize },
}

impl Nv12Input<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Packed(bytes) => bytes.len(),
            Self::Planes { luma_bytes, .. } => *luma_bytes + *luma_bytes / 2,
        }
    }

    fn remaining_mut(&mut self, offset: usize) -> &mut [u8] {
        match self {
            Self::Packed(bytes) => &mut bytes[offset..],
            Self::Planes { frame, luma_bytes } => {
                if offset < *luma_bytes {
                    &mut frame.data_mut(0)[offset..*luma_bytes]
                } else {
                    &mut frame.data_mut(1)[offset - *luma_bytes..*luma_bytes / 2]
                }
            }
        }
    }
}

/// Read a legacy raw frame, or request an IDR at a complete-frame boundary.
fn read_raw_nv12_frame(
    fifo: &mut impl std::io::Read,
    input: &mut Nv12Input<'_>,
    have_complete_frame: &mut bool,
    stop: &std::sync::atomic::AtomicBool,
    wait_readable: &mut impl FnMut(bool) -> std::io::Result<()>,
    idle_idr: Option<&AtomicBool>,
) -> std::io::Result<FrameRead> {
    let mut filled = 0;
    let frame_len = input.len();
    while filled < frame_len {
        if stop.load(Ordering::Acquire) {
            *have_complete_frame = false;
            return Ok(FrameRead::Stopped);
        }
        match fifo.read(input.remaining_mut(filled)) {
            Ok(0) => {
                // A reopened writer starts at a frame boundary. Discard any
                // partial frame left by the previous writer.
                filled = 0;
                *have_complete_frame = false;
                wait_readable(true)?;
            }
            Ok(n) => {
                *have_complete_frame = false;
                filled += n;
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
                && *have_complete_frame
                && idle_idr.is_some_and(|request| request.swap(false, Ordering::Relaxed)) =>
            {
                return Ok(FrameRead::RequestedIdr);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                wait_readable(false)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    *have_complete_frame = true;
    Ok(FrameRead::Full)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FrameRead {
    Full,
    Delta,
    Repeat,
    RequestedIdr,
    Ended,
    Stopped,
}

/// Read a tagged NV12 record. Retained pixels are valid only after a full
/// record in this reader epoch. Only full records acquire a full input buffer.
fn read_tagged_nv12_frame<'a>(
    fifo: &mut impl std::io::Read,
    full_frame: impl FnOnce() -> Nv12Input<'a>,
    have_complete_frame: &mut bool,
    stop: &std::sync::atomic::AtomicBool,
    wait_readable: &mut impl FnMut(bool) -> std::io::Result<()>,
    idle_idr: Option<&AtomicBool>,
    delta: Option<&mut Nv12Delta>,
) -> std::io::Result<FrameRead> {
    loop {
        if stop.load(Ordering::Acquire) {
            *have_complete_frame = false;
            return Ok(FrameRead::Stopped);
        }

        let mut tag = [0u8; 1];
        match fifo.read(&mut tag) {
            Ok(0) if *have_complete_frame => {
                *have_complete_frame = false;
                return Ok(FrameRead::Ended);
            }
            Ok(0) => wait_readable(true)?,
            Ok(1) => match tag[0] {
                0 => {
                    *have_complete_frame = false;
                    let mut input = full_frame();
                    let mut filled = 0;
                    let frame_len = input.len();
                    while filled < frame_len {
                        let plane = input.remaining_mut(filled);
                        if let Some(ended) = fill_tagged_payload(fifo, plane, stop, wait_readable)? {
                            return Ok(ended);
                        }
                        filled += plane.len();
                    }
                    *have_complete_frame = true;
                    return Ok(FrameRead::Full);
                }
                1 if *have_complete_frame => return Ok(FrameRead::Repeat),
                1 => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "repeat-v1 frame arrived before a complete full frame",
                    ));
                }
                2 if *have_complete_frame && delta.is_some() => {
                    *have_complete_frame = false;
                    let patch = delta.expect("row format negotiated");
                    let next = patch.read(fifo, stop, wait_readable)?;
                    *have_complete_frame = next == FrameRead::Delta;
                    return Ok(next);
                }
                _ => {
                    *have_complete_frame = false;
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "unknown repeat-v1 frame tag",
                    ));
                }
            },
            Ok(_) => unreachable!("one-byte tag buffer cannot read more than one byte"),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
                && *have_complete_frame
                && idle_idr.is_some_and(|request| request.swap(false, Ordering::Relaxed)) =>
            {
                // No newer record has started. The previous full pixels remain valid.
                return Ok(FrameRead::RequestedIdr);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                wait_readable(false)?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
}

fn fill_tagged_payload(
    fifo: &mut impl std::io::Read, mut bytes: &mut [u8], stop: &AtomicBool,
    wait_readable: &mut impl FnMut(bool) -> std::io::Result<()>,
) -> std::io::Result<Option<FrameRead>> {
    while !bytes.is_empty() {
        if stop.load(Ordering::Acquire) {
            return Ok(Some(FrameRead::Stopped));
        }
        match fifo.read(bytes) {
            Ok(0) => return Ok(Some(FrameRead::Ended)),
            Ok(n) => bytes = &mut bytes[n..],
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => wait_readable(false)?,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

const CAPTURE_MAX_ROW_SPANS: usize = 16;

struct Nv12Delta {
    width: usize,
    chroma_rows: usize,
    spans: Vec<(usize, usize)>,
    pixels: Vec<u8>,
}

impl Nv12Delta {
    fn new(width: usize, height: usize) -> Self {
        Self { width, chroma_rows: height / 2, spans: Vec::new(), pixels: Vec::new() }
    }

    fn read(
        &mut self, fifo: &mut impl std::io::Read, stop: &AtomicBool,
        wait_readable: &mut impl FnMut(bool) -> std::io::Result<()>,
    ) -> std::io::Result<FrameRead> {
        let invalid = || std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid NV12 row ranges");
        let mut count = [0];
        if let Some(ended) = fill_tagged_payload(fifo, &mut count, stop, wait_readable)? {
            return Ok(ended);
        }
        let count = usize::from(count[0]);
        if !(1..=CAPTURE_MAX_ROW_SPANS).contains(&count) {
            return Err(invalid());
        }
        let mut header = [0; CAPTURE_MAX_ROW_SPANS * 4];
        if let Some(ended) = fill_tagged_payload(fifo, &mut header[..count * 4], stop, wait_readable)? {
            return Ok(ended);
        }
        self.spans.clear();
        let mut previous_end = 0;
        let mut rows = 0;
        for span in header[..count * 4].chunks_exact(4) {
            let first = usize::from(u16::from_be_bytes([span[0], span[1]]));
            let count = usize::from(u16::from_be_bytes([span[2], span[3]]));
            let end = first + count;
            if first < previous_end || count == 0 || end > self.chroma_rows {
                return Err(invalid());
            }
            previous_end = end;
            rows += count;
            self.spans.push((first, count));
        }
        if rows * 2 >= self.chroma_rows {
            return Err(invalid());
        }
        let payload_bytes = rows * self.width * 3;
        // Keep initialized storage across large and small updates. The current
        // record overwrites its own prefix and only its spans reach the frame.
        if self.pixels.len() < payload_bytes {
            self.pixels.resize(payload_bytes, 0);
        }
        if let Some(ended) =
            fill_tagged_payload(fifo, &mut self.pixels[..payload_bytes], stop, wait_readable)?
        {
            return Ok(ended);
        }
        Ok(FrameRead::Delta)
    }

    fn update_frame(&self, frame: &mut ffmpeg_next::frame::Video) -> Result<()> {
        if unsafe { ffi::av_frame_is_writable(frame.as_mut_ptr()) } == 0 {
            // Partial updates need the unchanged pixels even when the
            // encoder still holds the previous frame.
            unsafe { av_result(ffi::av_frame_make_writable(frame.as_mut_ptr())) }
                .context("preserve retained NV12 pixels for row update")?;
        }
        let (ys, uvs) = (frame.stride(0), frame.stride(1));
        let mut remaining = self.pixels.as_slice();
        for &(first, rows) in &self.spans {
            let bytes = rows * self.width;
            let (y, more) = remaining.split_at(2 * bytes);
            let (uv, rest) = more.split_at(bytes);
            copy_plane(&mut frame.data_mut(0)[2 * first * ys..], ys, y, self.width, 2 * rows);
            copy_plane(&mut frame.data_mut(1)[first * uvs..], uvs, uv, self.width, rows);
            remaining = rest;
        }
        Ok(())
    }
}

fn wait_fifo_readable(fd: RawFd, signal_fd: Option<RawFd>, after_eof: bool) -> std::io::Result<bool> {
    let mut descriptors = [
        libc::pollfd { fd, events: libc::POLLIN, revents: 0 },
        libc::pollfd { fd: signal_fd.unwrap_or(-1), events: libc::POLLIN, revents: 0 },
    ];
    poll_encoder_input(&mut descriptors, if signal_fd.is_some() { -1 } else { 5 })?;
    // A named FIFO keeps reporting HUP after its writer disconnects. During
    // an allowed reopen, back off until another writer attaches or stop fires.
    let fifo_events = descriptors[0].revents;
    if after_eof && fifo_events & (libc::POLLIN | libc::POLLHUP) == libc::POLLHUP
        && descriptors[1].revents == 0
    {
        poll_encoder_input(&mut descriptors[1..], 5)?;
    }
    Ok(descriptors[1].revents != 0)
}

fn poll_encoder_input(descriptors: &mut [libc::pollfd], timeout_ms: libc::c_int) -> std::io::Result<()> {
    // SAFETY: the slice supplies every pollfd and stays borrowed for the call.
    if unsafe { libc::poll(descriptors.as_mut_ptr(), descriptors.len() as _, timeout_ms) } < 0 {
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codec_ids_select_matching_annex_b_packetizer() -> Result<()> {
        assert_eq!(packetizer_codec_for(ffmpeg_next::codec::Id::H264)?, Codec::H264);
        assert_eq!(packetizer_codec_for(ffmpeg_next::codec::Id::HEVC)?, Codec::Hevc);
        assert!(packetizer_codec_for(ffmpeg_next::codec::Id::MPEG4).is_err());

        ffmpeg_next::init()?;
        if let Some(codec) = ffmpeg_next::encoder::find_by_name("hevc_nvenc") {
            assert_eq!(codec.id(), ffmpeg_next::codec::Id::HEVC);
            assert_eq!(packetizer_codec_for(codec.id())?, Codec::Hevc);
        }
        Ok(())
    }

    #[test]
    fn native_x264_applies_the_software_rate_control_profiles() -> Result<()> {
        ffmpeg_next::init()?;
        if ffmpeg_next::encoder::find_by_name("libx264").is_none() {
            return Ok(());
        }
        for (fps, bitrate, quality, gop, buffer, aq_mode) in [
            (30, 4_000, 16, 60, 600_000, Some(3)),
            (30, 5_000, 16, 60, 550_000, None),
            (60, 12_000, 22, 60, 400_000, None),
        ] {
            let encoder = Encoder::new("libx264", 1920, 1200, fps, bitrate, quality, false)?;
            // The open encoder owns this context throughout the inspection.
            let context = unsafe { &*encoder.inner.as_ptr() };
            assert_eq!(context.rc_buffer_size, buffer, "x264 VBV buffer at {bitrate} kbit/s");
            assert_eq!(context.rc_max_rate, i64::from(bitrate) * 1000);
            assert_eq!(context.gop_size, gop);
            assert_eq!(context.max_b_frames, 0);
            if fps == 30 {
                assert_eq!(context.thread_count, 2);
            }
            if let Some(expected_mode) = aq_mode {
                let mut mode = 0;
                // This queries an integer option on the live libx264 context.
                unsafe { av_result(ffi::av_opt_get_int(context.priv_data, c"aq-mode".as_ptr(), 0, &mut mode)) }?;
                assert_eq!(mode, expected_mode, "the 4 Mbit/s text profile uses biased AQ");
            }
        }
        Ok(())
    }

    fn no_wait() -> impl FnMut(bool) -> std::io::Result<()> {
        |_| Ok(())
    }

    fn decode_luma_sequence(
        packets: &[VideoPacket],
        width: u32,
        height: u32,
    ) -> Result<Vec<u8>> {
        let codec_id = match packets.first().context("no packets to decode")?.codec {
            Codec::H264 => ffmpeg_next::codec::Id::H264,
            Codec::Hevc => ffmpeg_next::codec::Id::HEVC,
        };
        let codec = ffmpeg_next::decoder::find(codec_id)
            .context("find independent software decoder")?;
        let mut context = ffmpeg_next::codec::context::Context::new_with_codec(codec);
        context.set_threading(ffmpeg_next::codec::threading::Config::count(1));
        let mut decoder = context.decoder().video()?;
        let mut decoded_luma = Vec::new();
        for (pts, packet) in packets.iter().enumerate() {
            let mut input = ffmpeg_next::Packet::copy(&packet.data);
            input.set_pts(Some(pts as i64));
            input.set_dts(input.pts());
            decoder.send_packet(&input)?;
            let mut picture = ffmpeg_next::frame::Video::empty();
            decoder.receive_frame(&mut picture)?;
            let center = picture.stride(0) * (height as usize / 2) + width as usize / 2;
            decoded_luma.push(picture.data(0)[center]);
        }
        Ok(decoded_luma)
    }

    fn vaapi_surface_address(encoder: &Encoder) -> *const ffmpeg_next::ffi::AVFrame {
        let surface = encoder
            .repeat_surface
            .as_ref()
            .expect("tagged full retains uploaded surface");
        // SAFETY: upload_vaapi initializes this frame and the encoder owns it; pointer is compared only.
        unsafe { surface.as_ptr() }
    }

    enum FifoStep {
        Bytes(Vec<u8>),
        Eof,
        WouldBlock,
    }

    struct ScriptedFifo {
        steps: std::collections::VecDeque<FifoStep>,
        current: Option<std::io::Cursor<Vec<u8>>>,
    }

    impl std::io::Read for ScriptedFifo {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            loop {
                if let Some(current) = &mut self.current {
                    let count = current.read(buf)?;
                    if count > 0 {
                        return Ok(count);
                    }
                    self.current = None;
                }
                match self.steps.pop_front() {
                    Some(FifoStep::Bytes(bytes)) => {
                        self.current = Some(std::io::Cursor::new(bytes));
                    }
                    Some(FifoStep::Eof) => return Ok(0),
                    Some(FifoStep::WouldBlock) | None => return Err(std::io::ErrorKind::WouldBlock.into()),
                }
            }
        }
    }

    #[test]
    fn hevc_start_publishes_only_the_selected_encoder_output() -> Result<()> {
        use std::{cell::Cell, time::Instant};

        struct Candidate<'a>(&'a Cell<bool>);
        impl Drop for Candidate<'_> {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }

        let packet = |data: &'static [u8], is_idr, configured: bool| VideoPacket {
            data: data.into(),
            codec: Codec::Hevc,
            is_idr,
            generation: 0,
            encoded_at: Instant::now(),
            codec_config: configured.then(|| bytes::Bytes::from_static(b"parameter sets")),
            raw_revision: None,
            seq: 0,
        };

        let (_, initial) = start_hevc_low_power(|low_power| {
            assert!(low_power, "a working low-power start must stay selected");
            Ok(((), smallvec::smallvec![packet(b"low-power IDR", true, true)]))
        })?;
        assert_eq!(initial[0].data.as_ref(), b"low-power IDR");

        for output in [
            None,
            Some(VideoPacketList::new()),
            Some(smallvec::smallvec![packet(b"dependent fragment", false, false)]),
            Some(smallvec::smallvec![packet(b"IDR without parameter sets", true, false)]),
        ] {
            let dropped = Cell::new(false);
            let mut attempts = Vec::new();
            let (_, initial) = start_hevc_low_power(|low_power| {
                attempts.push(low_power);
                if low_power {
                    let candidate = Candidate(&dropped);
                    return Ok((Some(candidate), output.clone().context("encode failed")?));
                }
                assert!(dropped.get(), "release the candidate before retrying");
                Ok((None, smallvec::smallvec![packet(b"regular IDR", true, true)]))
            })?;
            assert_eq!(attempts, [true, false]);
            assert_eq!(initial.len(), 1);
            assert_eq!(initial[0].data.as_ref(), b"regular IDR");
        }

        let mut attempts = Vec::new();
        let failed = start_hevc_low_power::<()>(|low_power| {
            attempts.push(low_power);
            anyhow::bail!(if low_power { "low power failed" } else { "regular failed" });
        });
        assert_eq!(attempts, [true, false]);
        assert_eq!(failed.err().expect("regular startup failed").to_string(), "regular failed");
        Ok(())
    }

    #[test]
    fn copying_nv12_planes_preserves_nonimage_bytes() {
        let visible = [1, 2, 3, 4, 5, 6];
        let mut packed = [0; 8];
        copy_plane(&mut packed, 3, &visible, 3, 2);
        assert_eq!(packed, [1, 2, 3, 4, 5, 6, 0, 0]);

        let mut padded = [0; 10];
        copy_plane(&mut padded, 5, &visible, 3, 2);
        assert_eq!(padded, [1, 2, 3, 0, 0, 4, 5, 6, 0, 0]);
    }

    #[test]
    fn capture_row_records_patch_both_planes_without_changing_a_retained_frame() -> Result<()> {
        let (width, height) = (34usize, 12usize);
        let luma = width * height;
        let seed = vec![0x28; luma + luma / 2];
        let mut frame = allocate_nv12_frame(width as u32, height as u32, 0)?;
        load_packed_nv12(&mut frame, &seed)?;
        let mut retained = ffmpeg_next::frame::Video::empty();
        unsafe { av_result(ffi::av_frame_ref(retained.as_mut_ptr(), frame.as_ptr()))?; }

        let mut wire = vec![2, 2, 0, 0, 0, 1, 0, 3, 0, 1];
        for value in [0x58, 0x70] {
            wire.extend(vec![value; 2 * width]);
            wire.extend(vec![value + 1; width]);
        }
        let mut fifo = ScriptedFifo {
            steps: [FifoStep::Bytes(wire[..8].to_vec()), FifoStep::WouldBlock,
                    FifoStep::Bytes(wire[8..].to_vec())].into(),
            current: None,
        };
        let mut delta = Nv12Delta::new(width, height);
        let no_full_frame = || panic!("a row update or repeat must not prepare a full NV12 frame");
        let mut complete = true;
        let stop = AtomicBool::new(false);
        assert_eq!(read_tagged_nv12_frame(
            &mut fifo, no_full_frame, &mut complete,
            &stop, &mut no_wait(), None, Some(&mut delta),
        )?, FrameRead::Delta);
        assert!(complete);
        delta.update_frame(&mut frame)?;

        let mut smaller = vec![2, 1, 0, 2, 0, 1];
        smaller.extend(vec![0x40; 2 * width]);
        smaller.extend(vec![0x41; width]);
        smaller.push(1);
        let mut fifo = std::io::Cursor::new(smaller);
        assert_eq!(read_tagged_nv12_frame(
            &mut fifo, no_full_frame, &mut complete,
            &stop, &mut no_wait(), None, Some(&mut delta),
        )?, FrameRead::Delta);
        delta.update_frame(&mut frame)?;
        assert_eq!(read_tagged_nv12_frame(
            &mut fifo, no_full_frame, &mut complete,
            &stop, &mut no_wait(), None, Some(&mut delta),
        )?, FrameRead::Repeat);

        for (plane, rows) in [(0, height), (1, height / 2)] {
            for row in 0..rows {
                let pair = if plane == 0 { row / 2 } else { row };
                let expected = match pair {
                    0 => 0x58 + plane as u8,
                    2 => 0x40 + plane as u8,
                    3 => 0x70 + plane as u8,
                    _ => 0x28,
                };
                let start = row * frame.stride(plane);
                assert!(frame.data(plane)[start..start + width].iter().all(|&byte| byte == expected));
                let start = row * retained.stride(plane);
                assert!(retained.data(plane)[start..start + width].iter().all(|&byte| byte == 0x28));
            }
        }
        Ok(())
    }

    #[test]
    fn capture_row_records_require_a_seed_and_reject_truncation_or_overlapping_ranges() -> Result<()> {
        let stop = AtomicBool::new(false);
        let mut delta = Nv12Delta::new(16, 16);
        let mut frame = [0; 384];
        let mut complete = true;
        let mut truncated = std::io::Cursor::new([2, 1, 0, 2, 0, 1, 0x40]);
        assert_eq!(read_tagged_nv12_frame(
            &mut truncated, || Nv12Input::Packed(&mut frame), &mut complete,
            &stop, &mut no_wait(), None, Some(&mut delta),
        )?, FrameRead::Ended);
        assert!(!complete);
        for (seeded, wire) in [
            (false, [2, 1, 0, 2, 0, 1, 0, 0, 0, 0]),
            (true, [2, 2, 0, 2, 0, 2, 0, 3, 0, 1]),
            (true, [2, 2, 0, 2, 0, 1, 0, 8, 0, 1]),
        ] {
            complete = seeded;
            let error = read_tagged_nv12_frame(
                &mut std::io::Cursor::new(wire), || Nv12Input::Packed(&mut frame), &mut complete,
                &stop, &mut no_wait(), None, Some(&mut delta),
            ).unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
            assert!(!complete);
        }
        Ok(())
    }

    #[test]
    fn writing_next_nv12_frame_does_not_mutate_retained_avframe() -> Result<()> {
        let (width, height) = (4usize, 4usize);
        let mut frame = ffmpeg_next::frame::Video::new(
            ffmpeg_next::format::Pixel::NV12,
            width as u32,
            height as u32,
        );
        frame.data_mut(0).fill(0x11);
        frame.data_mut(1).fill(0x22);
        frame.set_color_range(ffmpeg_next::color::Range::MPEG);
        frame.set_pts(Some(42));

        let mut retained = ffmpeg_next::frame::Video::empty();
        unsafe {
            av_result(ffi::av_frame_ref(retained.as_mut_ptr(), frame.as_ptr()))?;
        }

        let next = vec![0x33; width * height * 3 / 2];
        load_packed_nv12(&mut frame, &next)?;
        assert_eq!(frame.color_range(), ffmpeg_next::color::Range::MPEG);
        assert_eq!(frame.pts(), Some(42));

        for row in 0..height {
            assert!(retained.data(0)[row * retained.stride(0)..row * retained.stride(0) + width]
                .iter()
                .all(|byte| *byte == 0x11));
            assert!(frame.data(0)[row * frame.stride(0)..row * frame.stride(0) + width]
                .iter()
                .all(|byte| *byte == 0x33));
        }
        for row in 0..height / 2 {
            assert!(retained.data(1)
                [row * retained.stride(1)..row * retained.stride(1) + width]
                .iter()
                .all(|byte| *byte == 0x22));
            assert!(frame.data(1)[row * frame.stride(1)..row * frame.stride(1) + width]
                .iter()
                .all(|byte| *byte == 0x33));
        }
        let writable = frame.data(0).as_ptr();
        load_packed_nv12(&mut frame, &next)?;
        assert_eq!(frame.data(0).as_ptr(), writable);
        Ok(())
    }

    #[test]
    fn fifo_reopen_keeps_the_next_raw_frame_intact() -> std::io::Result<()> {
        use std::{io::Cursor, sync::atomic::AtomicBool};

        struct ReopenedWriter {
            previous: Option<Cursor<&'static [u8]>>,
            current: Cursor<&'static [u8]>,
        }

        impl std::io::Read for ReopenedWriter {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if let Some(previous) = &mut self.previous {
                    let written = previous.read(buf)?;
                    if written == 0 {
                        self.previous = None;
                    }
                    return Ok(written);
                }
                self.current.read(buf)
            }
        }

        let mut fifo = ReopenedWriter {
            previous: Some(Cursor::new(&[1, 2])),
            current: Cursor::new(&[3, 4, 5, 6, 7, 8, 9, 10]),
        };
        let stop = AtomicBool::new(false);
        let mut frame = [0; 4];
        let mut have_complete = false;
        assert_eq!(read_raw_nv12_frame(&mut fifo, &mut Nv12Input::Packed(&mut frame), &mut have_complete, &stop, &mut no_wait(), None)?, FrameRead::Full);
        assert_eq!(frame, [3, 4, 5, 6]);
        assert_eq!(read_raw_nv12_frame(&mut fifo, &mut Nv12Input::Packed(&mut frame), &mut have_complete, &stop, &mut no_wait(), None)?, FrameRead::Full);
        assert_eq!(frame, [7, 8, 9, 10]);
        Ok(())
    }

    #[test]
    fn raw_idle_request_never_reuses_pixels_after_fragment_or_writer_loss() -> std::io::Result<()> {
        let mut fifo = ScriptedFifo {
            steps: [
                FifoStep::Bytes(vec![1, 2]), FifoStep::WouldBlock, FifoStep::Eof,
                FifoStep::WouldBlock, FifoStep::Bytes(vec![5, 6, 7, 8]),
            ].into(),
            current: None,
        };
        let stop = AtomicBool::new(false);
        let request = AtomicBool::new(true);
        let mut frame = [9; 4];
        let mut have_complete = true;
        let mut waits = Vec::new();
        let result = read_raw_nv12_frame(&mut fifo, &mut Nv12Input::Packed(&mut frame), &mut have_complete, &stop,
            &mut |eof| { waits.push(eof); Ok(()) }, Some(&request))?;
        assert_eq!(result, FrameRead::Full);
        assert_eq!(waits, [false, true, false]);
        assert_eq!(frame, [5, 6, 7, 8]);
        assert!(request.load(Ordering::Relaxed));

        assert_eq!(read_raw_nv12_frame(&mut fifo, &mut Nv12Input::Packed(&mut frame), &mut have_complete, &stop,
            &mut no_wait(), Some(&request))?, FrameRead::RequestedIdr);
        assert_eq!(frame, [5, 6, 7, 8]);
        assert!(!request.load(Ordering::Relaxed));
        Ok(())
    }

    #[test]
    fn tagged_full_then_repeat_reuses_same_payload_without_copying() -> std::io::Result<()> {
        use std::{io::Cursor, sync::atomic::AtomicBool};

        let payload = [0x11, 0x22, 0x33, 0x44];
        let mut fifo = Cursor::new([0x00, 0x11, 0x22, 0x33, 0x44, 0x01]);
        let stop = AtomicBool::new(false);
        let mut frame = [0; 4];
        let mut have_complete_frame = false;

        assert_eq!(
            read_tagged_nv12_frame(
                &mut fifo,
                || Nv12Input::Packed(&mut frame),
                &mut have_complete_frame,
                &stop,
                &mut no_wait(),
                None,
                None,
            )?,
            FrameRead::Full
        );
        assert!(have_complete_frame);
        assert_eq!(frame, payload);
        assert_eq!(
            read_tagged_nv12_frame(
                &mut fifo,
                || Nv12Input::Packed(&mut frame),
                &mut have_complete_frame,
                &stop,
                &mut no_wait(),
                None,
                None,
            )?,
            FrameRead::Repeat
        );
        assert_eq!(frame, payload);
        Ok(())
    }

    #[test]
    fn tagged_reader_distinguishes_full_from_retained_repeat() -> std::io::Result<()> {
        use std::{io::Cursor, sync::atomic::AtomicBool};

        let mut fifo = Cursor::new([0x00, 0x11, 0x22, 0x33, 0x44, 0x01]);
        let stop = AtomicBool::new(false);
        let mut frame = [0; 4];
        let mut have_complete_frame = false;

        let full = read_tagged_nv12_frame(
            &mut fifo,
            || Nv12Input::Packed(&mut frame),
            &mut have_complete_frame,
            &stop,
            &mut no_wait(),
            None,
            None,
        )?;
        let repeat = read_tagged_nv12_frame(
            &mut fifo,
            || Nv12Input::Packed(&mut frame),
            &mut have_complete_frame,
            &stop,
            &mut no_wait(),
            None,
            None,
        )?;

        assert_ne!(
            full, repeat,
            "reader must distinguish a retained repeat from full pixels"
        );
        assert_eq!(full, FrameRead::Full);
        assert_eq!(repeat, FrameRead::Repeat);
        Ok(())
    }

    #[test]
    fn tagged_repeat_requires_a_full_seed_and_unknown_tag_invalidates_it() {
        use std::{io::Cursor, sync::atomic::AtomicBool};

        let stop = AtomicBool::new(false);
        let mut frame = [0x11; 4];
        let mut have_complete_frame = false;
        let mut repeat_first = Cursor::new([0x01]);
        let error = read_tagged_nv12_frame(
            &mut repeat_first,
            || Nv12Input::Packed(&mut frame),
            &mut have_complete_frame,
            &stop,
            &mut no_wait(),
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(!have_complete_frame);
        assert_eq!(frame, [0x11; 4]);

        let mut unknown = Cursor::new([0x02]);
        have_complete_frame = true;
        let error = read_tagged_nv12_frame(
            &mut unknown,
            || Nv12Input::Packed(&mut frame),
            &mut have_complete_frame,
            &stop,
            &mut no_wait(),
            None,
            None,
        )
            .unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert!(!have_complete_frame);
    }

    #[test]
    fn tagged_partial_full_ends_epoch_and_next_full_reseeds() -> std::io::Result<()> {
        use std::{collections::VecDeque, sync::atomic::AtomicBool};

        let mut fifo = ScriptedFifo {
            steps: VecDeque::from([
                FifoStep::Bytes(vec![0x00, 0x11, 0x22]),
                FifoStep::Eof,
                FifoStep::Bytes(vec![0x00, 0x33, 0x44, 0x55, 0x66]),
            ]),
            current: None,
        };
        let stop = AtomicBool::new(false);
        let mut frame = [0; 4];
        let mut have_complete_frame = true;

        assert_eq!(
            read_tagged_nv12_frame(
                &mut fifo,
                || Nv12Input::Packed(&mut frame),
                &mut have_complete_frame,
                &stop,
                &mut no_wait(),
                None,
                None,
            )?,
            FrameRead::Ended
        );
        assert!(!have_complete_frame);
        assert_eq!(
            read_tagged_nv12_frame(
                &mut fifo,
                || Nv12Input::Packed(&mut frame),
                &mut have_complete_frame,
                &stop,
                &mut no_wait(),
                None,
                None,
            )?,
            FrameRead::Full
        );
        assert!(have_complete_frame);
        assert_eq!(frame, [0x33, 0x44, 0x55, 0x66]);
        Ok(())
    }

    #[test]
    fn tagged_initial_empty_fifo_waits_for_first_full() -> std::io::Result<()> {
        use std::{collections::VecDeque, sync::atomic::AtomicBool};

        let mut fifo = ScriptedFifo {
            steps: VecDeque::from([
                FifoStep::Eof,
                FifoStep::Bytes(vec![0x00, 0x33, 0x44, 0x55, 0x66]),
            ]),
            current: None,
        };
        let stop = AtomicBool::new(false);
        let mut frame = [0; 4];
        let mut have_complete_frame = false;

        assert_eq!(
            read_tagged_nv12_frame(
                &mut fifo,
                || Nv12Input::Packed(&mut frame),
                &mut have_complete_frame,
                &stop,
                &mut no_wait(),
                None,
                None,
            )?,
            FrameRead::Full
        );
        assert!(have_complete_frame);
        assert_eq!(frame, [0x33, 0x44, 0x55, 0x66]);
        Ok(())
    }

    #[test]
    fn a_partial_new_picture_has_priority_over_an_idle_idr() -> std::io::Result<()> {
        let mut fifo = ScriptedFifo {
            steps: [
                FifoStep::Bytes(vec![0, 5, 6]),
                FifoStep::WouldBlock,
                FifoStep::Bytes(vec![7, 8]),
            ].into(),
            current: None,
        };
        let mut frame = [1, 2, 3, 4];
        let mut valid = true;
        let pending = AtomicBool::new(true);
        let stopped = AtomicBool::new(false);
        let mut waited = false;
        let mut wait = |after_eof: bool| {
            assert!(!after_eof);
            waited = true;
            Ok(())
        };
        assert_eq!(
            read_tagged_nv12_frame(&mut fifo, || Nv12Input::Packed(&mut frame), &mut valid, &stopped, &mut wait, Some(&pending), None)?,
            FrameRead::Full,
        );
        assert!(waited && valid);
        assert_eq!(frame, [5, 6, 7, 8]);
        assert!(pending.load(Ordering::Relaxed), "the caller will force the new picture to an IDR");
        Ok(())
    }

    #[test]
    fn tight_capture_input_reads_both_planes_without_changing_avc() -> Result<()> {
        let (width, height) = (64, 34);
        let luma = (width * height) as usize;
        let expected: Vec<_> = (0..luma + luma / 2).map(|index| (index % 179 + 24) as u8).collect();
        let stop = AtomicBool::new(false);
        for tagged in [false, true] {
            let mut reference = Encoder::new("libx264", width, height, 30, 4_000, 16, false)?;
            let mut direct = Encoder::new("libx264", width, height, 30, 4_000, 16, false)?;
            let mut steps = std::collections::VecDeque::new();
            if tagged {
                steps.push_back(FifoStep::Bytes([&[0u8][..], &expected[..luma + 7]].concat()));
            } else {
                // A legacy writer can close after filling part of the old luma plane.
                steps.push_back(FifoStep::Bytes(vec![0; 31]));
                steps.push_back(FifoStep::Eof);
                steps.push_back(FifoStep::Bytes(expected[..luma + 7].to_vec()));
            }
            steps.push_back(FifoStep::WouldBlock);
            steps.push_back(FifoStep::Bytes(expected[luma + 7..].to_vec()));
            if tagged {
                steps.push_back(FifoStep::Bytes(vec![1]));
            }
            let mut fifo = ScriptedFifo { steps, current: None };
            {
                let input = direct.packed_input_frame().context("tight frame must accept direct reads")?;
                let mut complete = false;
                let read = if tagged {
                    read_tagged_nv12_frame(&mut fifo, || input, &mut complete, &stop, &mut no_wait(), None, None)?
                } else {
                    let mut input = input;
                    read_raw_nv12_frame(&mut fifo, &mut input, &mut complete, &stop, &mut no_wait(), None)?
                };
                assert_eq!(read, FrameRead::Full);
                if tagged {
                    assert_eq!(
                        read_tagged_nv12_frame(&mut fifo, || panic!("repeat must keep the existing frame"),
                            &mut complete, &stop, &mut no_wait(), None, None)?,
                        FrameRead::Repeat,
                    );
                }
            }
            assert_eq!(&direct.frame.data(0)[..luma], &expected[..luma]);
            assert_eq!(&direct.frame.data(1)[..luma / 2], &expected[luma..]);
            let reference = reference.encode(&expected, true)?;
            let output = direct.encode_loaded_pixels(true, InputFrameMode::Full)?;
            assert_eq!(reference.len(), 1);
            assert_eq!(output.len(), 1);
            assert_eq!(reference[0].data, output[0].data);
        }
        Ok(())
    }

    #[test]
    fn padded_native_frames_keep_the_staging_input() -> Result<()> {
        let mut encoder = Encoder::new("libx264", 34, 32, 30, 4_000, 16, false)?;
        assert!(encoder.packed_input_frame().is_none());
        let packet = encoder.encode(&vec![128; 34 * 32 * 3 / 2], true)?;
        assert!(packet[0].is_idr && packet[0].codec_config.is_some());
        Ok(())
    }

    #[test]
    fn raw_fifo_keeps_tag_like_first_bytes_unchanged() -> std::io::Result<()> {
        use std::{io::Cursor, sync::atomic::AtomicBool};

        let stop = AtomicBool::new(false);
        for first in [0x00, 0x01] {
            let expected = [first, 0x22, 0x33];
            let mut fifo = Cursor::new(expected);
            let mut frame = [0; 3];
            assert_eq!(read_raw_nv12_frame(&mut fifo, &mut Nv12Input::Packed(&mut frame), &mut false, &stop, &mut no_wait(), None)?, FrameRead::Full);
            assert_eq!(frame, expected);
        }
        Ok(())
    }

    #[test]
    fn nonblocking_fifo_wait_handles_fragmented_data_and_stop() -> std::io::Result<()> {
        use std::{
            io::Write,
            os::fd::{AsRawFd, FromRawFd},
        };

        fn pipe() -> std::io::Result<(std::fs::File, std::fs::File)> {
            let mut fds = [-1; 2];
            if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) } < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(unsafe {
                (std::fs::File::from_raw_fd(fds[0]), std::fs::File::from_raw_fd(fds[1]))
            })
        }

        let (mut reader, mut writer) = pipe()?;
        writer.write_all(&[1, 2])?;
        let (release_tail, wait_for_release) = std::sync::mpsc::channel();
        let tail = std::thread::spawn(move || -> std::io::Result<()> {
            wait_for_release
                .recv()
                .expect("reader did not reach WouldBlock wait");
            writer.write_all(&[3, 4])
        });
        let (_stop, wake) = EncoderStop::channel();
        let mut frame = [0; 4];
        let mut waits = 0;
        let reader_fd = reader.as_raw_fd();
        let ready = {
            let mut release_tail = Some(release_tail);
            let mut wait = |after_eof| {
                waits += 1;
                if let Some(release) = release_tail.take() {
                    release.send(()).expect("fragment writer stopped early");
                }
                wake.wait_readable(reader_fd, after_eof)
            };
            read_raw_nv12_frame(&mut reader, &mut Nv12Input::Packed(&mut frame), &mut false, &wake.stopped, &mut wait, None)?
        };
        assert_eq!(ready, FrameRead::Full);
        tail.join().expect("fragment writer panicked")?;
        assert_eq!(frame, [1, 2, 3, 4]);
        assert!(waits > 0, "fragmented payload must wait for FIFO readiness");

        let (mut reader, mut writer) = pipe()?;
        writer.write_all(&[0, 5, 6])?;
        let (release_tail, wait_for_release) = std::sync::mpsc::channel();
        let tail = std::thread::spawn(move || -> std::io::Result<()> {
            wait_for_release
                .recv()
                .expect("reader did not reach tagged WouldBlock wait");
            writer.write_all(&[7, 8])
        });
        let (_stop, wake) = EncoderStop::channel();
        let mut frame = [0; 4];
        let mut have_complete_frame = false;
        let mut waits = 0;
        let reader_fd = reader.as_raw_fd();
        let result = {
            let mut release_tail = Some(release_tail);
            let mut wait = |after_eof| {
                waits += 1;
                if let Some(release) = release_tail.take() {
                    release.send(()).expect("tagged fragment writer stopped early");
                }
                wake.wait_readable(reader_fd, after_eof)
            };
            read_tagged_nv12_frame(
                &mut reader,
                || Nv12Input::Packed(&mut frame),
                &mut have_complete_frame,
                &wake.stopped,
                &mut wait,
                None,
                None,
            )?
        };
        assert_eq!(result, FrameRead::Full);
        tail.join().expect("tagged fragment writer panicked")?;
        assert!(have_complete_frame);
        assert_eq!(frame, [5, 6, 7, 8]);
        assert!(waits > 0, "fragmented tagged payload must wait for FIFO readiness");

        let (mut reader, _writer) = pipe()?;
        let (stop, wake) = EncoderStop::channel();
        let _retained_sender = stop.keyframe_signal().expect("native wake socket");
        assert!(wake.signal.is_some());
        let (polling, entered) = std::sync::mpsc::channel();
        let idle = std::thread::spawn(move || {
            let reader_fd = reader.as_raw_fd();
            let mut have_complete_frame = false;
            let mut wait = |after_eof| {
                let _ = polling.send(after_eof);
                wake.wait_readable(reader_fd, after_eof)
            };
            read_tagged_nv12_frame(
                &mut reader,
                || panic!("a stop without a full record must not prepare a frame"),
                &mut have_complete_frame,
                &wake.stopped,
                &mut wait,
                None,
                None,
            )
        });
        assert!(!entered.recv_timeout(std::time::Duration::from_secs(2)).unwrap());
        let periodic_wake = entered.recv_timeout(std::time::Duration::from_millis(75));
        drop(stop);
        assert_eq!(idle.join().expect("idle reader panicked")?, FrameRead::Stopped);
        assert_eq!(periodic_wake, Err(std::sync::mpsc::RecvTimeoutError::Timeout));
        Ok(())
    }

    #[tokio::test]
    async fn native_tagged_idle_request_emits_a_keyframe_before_the_next_capture_record() -> Result<()> {
        check_native_idle_request("libx264", (32, 32), 30, 4_000, 23, Some(".repeat-v1")).await.map(drop)
    }

    #[tokio::test]
    async fn native_raw_idle_request_emits_a_keyframe_before_the_next_capture_record() -> Result<()> {
        check_native_idle_request("libx264", (32, 32), 30, 4_000, 23, None).await.map(drop)
    }

    #[tokio::test]
    async fn native_capture_encodes_row_updates_like_full_frames() -> Result<()> {
        for size in [(32, 32), (34, 32)] {
            let full = check_native_idle_request("libx264", size, 30, 4_000, 23, Some(".repeat-v1")).await?;
            let rows = check_native_idle_request("libx264", size, 30, 4_000, 23, Some(CAPTURE_FIFO_ROWS_SUFFIX)).await?;
            for (full, rows) in full.iter().zip(&rows) {
                assert_eq!(rows.data, full.data);
                assert_eq!(rows.codec_config, full.codec_config);
                assert_eq!(rows.is_idr, full.is_idr);
                assert_eq!(rows.raw_revision, full.raw_revision);
            }
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a VAAPI AVC render device"]
    async fn vaapi_avc_idle_request_encodes_retained_pixels_before_the_next_capture_record() -> Result<()> {
        check_native_idle_request("h264_vaapi", (1_024, 600), 60, 4_000, 16, Some(CAPTURE_FIFO_ROWS_SUFFIX)).await.map(drop)
    }

    #[tokio::test]
    #[ignore = "requires a VAAPI HEVC Main render device"]
    async fn vaapi_hevc_idle_request_encodes_retained_pixels_before_the_next_capture_record() -> Result<()> {
        check_native_idle_request("hevc_vaapi", (1_920, 1_200), 120, 44_000, 16, Some(CAPTURE_FIFO_ROWS_SUFFIX)).await.map(drop)
    }

    async fn check_native_idle_request(
        encoder: &'static str,
        (width, height): (u32, u32),
        fps: u32,
        bitrate: u32,
        quality: u32,
        tagged_suffix: Option<&str>,
    ) -> Result<[VideoPacket; 3]> {
        use std::{io::Write, os::unix::ffi::OsStrExt, time::Duration};
        use tokio::io::AsyncWriteExt;

        let private = tempfile::tempdir()?;
        let repeat_records = tagged_suffix.is_some();
        let path = private.path().join(format!("capture.fifo{}", tagged_suffix.unwrap_or("")));
        let name = CString::new(path.as_os_str().as_bytes())?;
        // SAFETY: name is NUL-terminated and lives through mkfifo.
        if unsafe { libc::mkfifo(name.as_ptr(), 0o600) } < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let mut input = tokio::net::unix::pipe::OpenOptions::new()
            .read_write(true).open_sender(&path)?;
        let luma = (width * height) as usize;
        let full = |level| {
            let prefix = usize::from(repeat_records);
            let mut record = vec![128; prefix + luma * 3 / 2];
            if repeat_records {
                record[0] = 0;
            }
            record[prefix..prefix + luma].fill(level);
            record
        };
        let (tx, mut rx) = tokio::sync::broadcast::channel(8);
        let pending = Arc::new(AtomicBool::new(false));
        let worker_pending = pending.clone();
        let (stop, wake) = EncoderStop::channel();
        let signal = stop.keyframe_signal();
        let worker = tokio::task::spawn_blocking(move || {
            run(path.to_str().context("test FIFO path")?, encoder, width, height, fps, bitrate, quality,
                false, tx, &crate::stream::VideoSessions::default(), 0, worker_pending, wake,
                crate::latency::LatencyTracker::new(0), repeat_records)
        });
        tokio::time::timeout(Duration::from_secs(2), input.write_all(&full(48))).await??;
        let first = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await??;
        assert_eq!(first.raw_revision, repeat_records.then_some(1));
        let request = || -> Result<()> {
            pending.store(true, Ordering::Relaxed);
            if let Some(mut signal) = signal.as_deref() {
                signal.write_all(&[1])?;
            }
            Ok(())
        };

        request()?;
        let repeat = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await
            .context("idle keyframe waited for another capture record")??;
        assert!(repeat.is_idr && repeat.codec_config.is_some());
        assert_eq!(repeat.raw_revision, first.raw_revision);
        request()?;
        assert!(tokio::time::timeout(Duration::from_millis(60), rx.recv()).await.is_err(),
            "only one extra IDR may be generated between capture records");
        let middle = (height / 4) as u16;
        let changed_record = if tagged_suffix == Some(CAPTURE_FIFO_ROWS_SUFFIX) {
            let mut rows = vec![2, 1];
            rows.extend(middle.to_be_bytes());
            rows.extend(1u16.to_be_bytes());
            rows.extend(vec![208; 2 * width as usize]);
            rows.extend(vec![128; width as usize]);
            rows
        } else {
            let mut pixels = full(48);
            let offset = usize::from(repeat_records) + 2 * usize::from(middle) * width as usize;
            pixels[offset..offset + 2 * width as usize].fill(208);
            pixels
        };
        tokio::time::timeout(Duration::from_secs(2), input.write_all(&changed_record)).await??;
        let changed = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await??;
        assert!(changed.is_idr && changed.codec_config.is_some());
        assert_eq!(changed.raw_revision, repeat_records.then_some(2));
        let packets = [first, repeat, changed];
        let pixels = decode_luma_sequence(&packets, width, height)?;
        assert!(pixels[0].abs_diff(pixels[1]) <= 2);
        assert!(pixels[1].abs_diff(pixels[2]) >= 80);

        drop(stop);
        tokio::time::timeout(Duration::from_secs(2), worker).await???;
        Ok(packets)
    }

    #[test]
    fn native_fifo_waits_for_the_first_writer_and_recovers_legacy_reopen() -> std::io::Result<()> {
        use std::{
            fs::OpenOptions,
            io::Write,
            os::unix::{ffi::OsStrExt, fs::OpenOptionsExt},
            sync::mpsc,
            time::Duration,
        };

        let temp = tempfile::tempdir()?;
        let path = temp.path().join("native-input.fifo");
        let fifo_name = CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: the string is NUL-terminated and owned for the call.
        if unsafe { libc::mkfifo(fifo_name.as_ptr(), 0o600) } < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let mut reader = OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK).open(&path)?;
        let (stop, wake) = EncoderStop::channel();
        let (waiting, entered) = mpsc::channel();
        let task = std::thread::spawn(move || -> std::io::Result<[u8; 4]> {
            let fd = reader.as_raw_fd();
            let mut frame = [0; 4];
            let mut wait = |after_eof| {
                let _ = waiting.send(after_eof);
                wake.wait_readable(fd, after_eof)
            };
            assert_eq!(read_raw_nv12_frame(&mut reader, &mut Nv12Input::Packed(&mut frame), &mut false, &wake.stopped, &mut wait, None)?, FrameRead::Full);
            Ok(frame)
        });
        assert!(entered.recv_timeout(Duration::from_secs(2)).unwrap());
        let open_writer = || OpenOptions::new().write(true).custom_flags(libc::O_NONBLOCK).open(&path);
        open_writer()?.write_all(&[1, 2])?;
        while !entered.recv_timeout(Duration::from_secs(2)).unwrap() {}
        open_writer()?.write_all(&[5, 6, 7, 8])?;
        assert_eq!(task.join().expect("FIFO reader panicked")?, [5, 6, 7, 8]);
        drop(stop);
        Ok(())
    }

    #[test]
    fn retained_repeat_matches_reload_with_forced_idr_and_changed_successor() -> Result<()> {
        let (width, height) = (64, 64);
        let frame_size = (width * height * 3 / 2) as usize;
        let mut first = vec![128; frame_size];
        first[..(width * height) as usize].fill(48);
        let mut changed = first.clone();
        changed[..(width * height) as usize].fill(208);

        let mut reloaded = Encoder::new("libx264", width, height, 30, 4_000, 23, false)?;
        let mut retained = Encoder::new("libx264", width, height, 30, 4_000, 23, false)?;

        let reference_first = reloaded.encode(&first, true)?;
        let retained_first = retained.encode(&first, true)?;
        let reference_repeat = reloaded.encode(&first, true)?;
        let retained_repeat = retained.repeat_frame(true)?;
        let reference_changed = reloaded.encode(&changed, false)?;
        let retained_changed = retained.encode(&changed, false)?;

        for (reference, actual) in [
            (&reference_first, &retained_first),
            (&reference_repeat, &retained_repeat),
            (&reference_changed, &retained_changed),
        ] {
            assert_eq!(reference.len(), actual.len());
            for (reference, actual) in reference.iter().zip(actual) {
                assert_eq!(reference.data, actual.data);
                assert_eq!(reference.is_idr, actual.is_idr);
                assert_eq!(reference.codec_config, actual.codec_config);
            }
        }
        assert!(retained_repeat[0].is_idr, "forced IDR on retained pixels");
        assert_ne!(retained_repeat[0].data, retained_changed[0].data);
        assert_eq!(retained.pts, 3, "full, repeat, and changed full advance PTS");

        let decoded_luma = decode_luma_sequence(
            &[
                retained_first[0].clone(),
                retained_repeat[0].clone(),
                retained_changed[0].clone(),
            ],
            width,
            height,
        )?;
        assert!(decoded_luma[1].abs_diff(decoded_luma[0]) <= 2);
        assert!(decoded_luma[2].abs_diff(decoded_luma[1]) >= 80);
        Ok(())
    }

    #[test]
    #[ignore = "requires a VAAPI AVC render device"]
    fn vaapi_retained_repeat_forces_idr_and_preserves_changed_successor() -> Result<()> {
        let (width, height) = (1024, 600);
        let luma_bytes = (width * height) as usize;
        let mut first = vec![128; luma_bytes * 3 / 2];
        first[..luma_bytes].fill(48);
        let mut changed = first.clone();
        changed[..luma_bytes].fill(208);
        let mut encoder = Encoder::new("h264_vaapi", width, height, 60, 4_000, 16, false)?;

        let initial = encoder.encode(&first, false)?;
        let repeated = encoder.repeat_frame(true)?;
        let successor = encoder.encode(&changed, false)?;
        for packets in [&initial, &repeated, &successor] {
            assert_eq!(packets.len(), 1, "one AVC access unit per input frame");
        }
        assert!(initial[0].is_idr, "initial VAAPI picture is independently decodable");
        assert!(repeated[0].is_idr, "forced IDR on retained VAAPI pixels");
        assert!(repeated[0].codec_config.is_some());
        assert_eq!(encoder.pts, 3, "full, repeat, and changed full advance PTS");
        assert_eq!(encoder.vaapi_uploads.get(), 2, "repeat does not upload VAAPI pixels");

        let decoded = decode_luma_sequence(
            &[initial[0].clone(), repeated[0].clone(), successor[0].clone()],
            width,
            height,
        )?;
        assert!(decoded[1].abs_diff(decoded[0]) <= 6);
        assert!(decoded[2].abs_diff(decoded[1]) >= 80);
        Ok(())
    }

    #[test]
    #[ignore = "requires a VAAPI AVC render device"]
    fn vaapi_tagged_repeats_reuse_surface_until_next_full() -> Result<()> {
        let (width, height) = (1024, 600);
        let luma_bytes = (width * height) as usize;
        let mut pixels = vec![128; luma_bytes * 3 / 2];
        pixels[..luma_bytes].fill(48);
        let mut changed = pixels.clone();
        changed[..luma_bytes].fill(208);
        let mut encoder = Encoder::new("h264_vaapi", width, height, 60, 4_000, 16, false)?;

        let initial = encoder.encode(&pixels, false)?;
        let first_surface = vaapi_surface_address(&encoder);
        let repeat = encoder.repeat_frame(false)?;
        assert_eq!(
            vaapi_surface_address(&encoder),
            first_surface,
            "first repeat must submit the retained surface"
        );
        assert_eq!(
            encoder.repeat_surface.as_ref().unwrap().pts(),
            Some(1)
        );
        assert_eq!(
            encoder.repeat_surface.as_ref().unwrap().kind(),
            ffmpeg_next::picture::Type::None
        );
        let forced_repeat = encoder.repeat_frame(true)?;
        assert_eq!(
            vaapi_surface_address(&encoder),
            first_surface,
            "forced-IDR repeat must keep the same surface"
        );
        assert_eq!(
            encoder.repeat_surface.as_ref().unwrap().pts(),
            Some(2)
        );
        assert_eq!(
            encoder.repeat_surface.as_ref().unwrap().kind(),
            ffmpeg_next::picture::Type::I
        );
        let successor = encoder.encode(&changed, false)?;

        for packets in [&initial, &repeat, &forced_repeat, &successor] {
            assert_eq!(packets.len(), 1, "one AVC access unit per input frame");
        }
        assert!(forced_repeat[0].is_idr, "forced IDR on retained surface");
        assert_eq!(encoder.vaapi_uploads.get(), 2, "full frames upload; repeats do not");
        assert_eq!(encoder.pts, 4, "each full and repeat advances PTS");
        Ok(())
    }

    #[test]
    #[ignore = "requires a VAAPI AVC render device"]
    fn vaapi_encoder_emits_configured_idrs() -> Result<()> {
        let (width, height) = (1024, 600);
        let mut encoder = Encoder::new("h264_vaapi", width, height, 60, 4_000, 16, false)?;
        let mut nv12 = vec![128; (width * height * 3 / 2) as usize];
        for index in 0..5 {
            nv12[..(width * height) as usize].fill(32 + index * 32);
            let force_idr = index == 3;
            let packets = encoder.encode(&nv12, force_idr)?;
            assert_eq!(packets.len(), 1, "access units at picture {index}");
            let independent = index == 0 || force_idr;
            assert_eq!(packets[0].is_idr, independent, "IDR status at picture {index}");
            assert_eq!(
                packets[0].codec_config.is_some(),
                independent,
                "parameter sets at picture {index}"
            );
        }
        Ok(())
    }

    #[test]
    #[ignore = "requires a VAAPI HEVC Main render device"]
    fn vaapi_hevc_decodes_immediately_from_initial_and_requested_iraps() -> Result<()> {
        let (width, height) = (1920, 1200);
        let luma_bytes = (width * height) as usize;
        for bitrate in [44_000, 60_000] {
            let mut encoder = Encoder::new("hevc_vaapi", width, height, 120, bitrate, 16, false)?;
            let mut nv12 = vec![128; luma_bytes * 3 / 2];
            let decoder_codec = ffmpeg_next::decoder::find(ffmpeg_next::codec::Id::HEVC)
                .context("find independent software HEVC decoder")?;
            let mut decoder = None;
            for index in 0..8 {
                let expected_luma = match index {
                    0 => 32,
                    1 => 56,
                    2 => 80,
                    3 => 104,
                    4 => 128,
                    5 | 6 => 152,
                    _ => 208,
                };
                let repeat = index == 6;
                let force_idr = index == 3 || index == 6;
                if !repeat {
                    nv12[..luma_bytes].fill(expected_luma);
                }
                // Require the packet before submitting another frame or EOS.
                let packets = match index {
                    5 | 7 => encoder.encode(&nv12, force_idr)?,
                    6 => encoder.repeat_frame(force_idr)?,
                    _ => encoder.encode(&nv12, force_idr)?,
                };
                assert_eq!(packets.len(), 1, "access units at picture {index}, {bitrate} kbps");
                let packet = &packets[0];
                let entry = index == 0 || force_idr;
                assert_eq!(packet.codec, Codec::Hevc);
                assert_eq!(packet.is_idr, entry, "IRAP status at picture {index}");
                assert_eq!(packet.codec_config.is_some(), entry, "parameter sets at picture {index}");

                if entry {
                    let mut context = ffmpeg_next::codec::context::Context::new_with_codec(decoder_codec);
                    context.set_threading(ffmpeg_next::codec::threading::Config::count(1));
                    decoder = Some(context.decoder().video()?);
                }
                let decoder = decoder.as_mut().expect("IRAP opens the decoder");
                let mut input = ffmpeg_next::Packet::copy(&packet.data);
                input.set_pts(Some(i64::from(index)));
                input.set_dts(input.pts());
                decoder.send_packet(&input)?;
                let mut picture = ffmpeg_next::frame::Video::empty();
                decoder.receive_frame(&mut picture)
                    .with_context(|| format!("decode picture {index} immediately at {bitrate} kbps"))?;
                assert_eq!((picture.width(), picture.height()), (width, height));
                assert_eq!(picture.pts(), input.pts());
                let center = picture.stride(0) * (height as usize / 2) + width as usize / 2;
                assert!(picture.data(0)[center].abs_diff(expected_luma) <= 6);
            }
            assert_eq!(encoder.vaapi_uploads.get(), 7, "one upload per full frame");
        }
        Ok(())
    }
}
