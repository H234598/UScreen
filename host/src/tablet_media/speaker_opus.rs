use std::ffi::{c_int, c_void};
use std::mem::size_of;
use std::ptr::NonNull;

use anyhow::{ensure, Context, Result};
use libloading::Library;

const SAMPLE_RATE: i32 = 48_000;
const CHANNELS: c_int = 2;
const FRAME_SAMPLES_PER_CHANNEL: c_int = 480;
const SAMPLE_COUNT: usize = FRAME_SAMPLES_PER_CHANNEL as usize * CHANNELS as usize;
const OPUS_OK: c_int = 0;
const OPUS_APPLICATION_RESTRICTED_LOWDELAY: c_int = 2051;
const OPUS_SET_BITRATE_REQUEST: c_int = 4002;
const OPUS_SET_VBR_REQUEST: c_int = 4006;

pub(super) const PCM_BYTES: usize = SAMPLE_COUNT * size_of::<i16>();

#[derive(Clone, Copy)]
pub(super) enum SpeakerOpusMode {
    Legacy,
    Pan72,
}

impl SpeakerOpusMode {
    pub(super) const fn packet_bytes(self) -> usize {
        match self {
            Self::Legacy => 120,
            Self::Pan72 => 90,
        }
    }
}

type CreateEncoder = unsafe extern "C" fn(i32, c_int, c_int, *mut c_int) -> *mut c_void;
type ConfigureEncoder = unsafe extern "C" fn(*mut c_void, c_int, ...) -> c_int;
type EncodePacket = unsafe extern "C" fn(*mut c_void, *const i16, c_int, *mut u8, i32) -> i32;
type DestroyEncoder = unsafe extern "C" fn(*mut c_void);

pub(super) struct SpeakerOpusEncoder {
    state: NonNull<c_void>,
    mode: SpeakerOpusMode,
    encode_packet: EncodePacket,
    destroy: DestroyEncoder,
    // The function pointers remain valid through Drop.
    _library: Library,
}

// SAFETY: libopus keeps the encoder state in its own allocation with no thread
// affinity. This wrapper owns that allocation, requires exclusive access for
// all calls on it, and keeps the library loaded if moved to another worker.
unsafe impl Send for SpeakerOpusEncoder {}

impl SpeakerOpusEncoder {
    pub(super) fn open(mode: SpeakerOpusMode) -> Result<Self> {
        // SAFETY: Load the system libopus by its stable ABI soname and resolve
        // functions with the signatures in opus.h before creating a state.
        let library = unsafe { Library::new("libopus.so.0") }.context("Could not load libopus")?;
        let (create, configure, encode_packet, destroy) = unsafe {
            (
                *library.get::<CreateEncoder>(b"opus_encoder_create\0")?,
                *library.get::<ConfigureEncoder>(b"opus_encoder_ctl\0")?,
                *library.get::<EncodePacket>(b"opus_encode\0")?,
                *library.get::<DestroyEncoder>(b"opus_encoder_destroy\0")?,
            )
        };
        let mut status = OPUS_OK;
        // SAFETY: The configuration uses valid libopus arguments and status
        // points to a writable C int for the result of the allocation.
        let state = unsafe {
            create(
                SAMPLE_RATE,
                CHANNELS,
                OPUS_APPLICATION_RESTRICTED_LOWDELAY,
                &mut status,
            )
        };
        let state = NonNull::new(state)
            .with_context(|| format!("Could not create the libopus encoder ({status})"))?;
        let encoder = Self {
            state,
            mode,
            encode_packet,
            destroy,
            _library: library,
        };
        ensure!(
            status == OPUS_OK,
            "libopus encoder creation failed ({status})"
        );
        let bitrate = mode.packet_bytes() as c_int * 8 * (SAMPLE_RATE / FRAME_SAMPLES_PER_CHANNEL);
        for (request, value, setting) in [
            (OPUS_SET_BITRATE_REQUEST, bitrate, "bitrate"),
            (OPUS_SET_VBR_REQUEST, 0, "constant bitrate"),
        ] {
            // SAFETY: These two SET requests each take one opus_int32. The
            // encoder state is valid and still exclusively owned here.
            let status = unsafe { configure(encoder.state.as_ptr(), request, value) };
            ensure!(
                status == OPUS_OK,
                "Could not set libopus {setting} ({status})"
            );
        }
        Ok(encoder)
    }

    pub(super) fn mode(&self) -> SpeakerOpusMode {
        self.mode
    }

    pub(super) fn encode(&mut self, pcm: &[u8; PCM_BYTES]) -> Result<Vec<u8>> {
        let mut samples = [0i16; SAMPLE_COUNT];
        for (sample, bytes) in samples.iter_mut().zip(pcm.chunks_exact(2)) {
            *sample = i16::from_le_bytes([bytes[0], bytes[1]]);
        }

        let packet_bytes = self.mode.packet_bytes();
        let mut packet = vec![0; packet_bytes];
        // SAFETY: samples holds one interleaved stereo frame and packet
        // provides all negotiated bytes of writable output storage.
        let written = unsafe {
            (self.encode_packet)(
                self.state.as_ptr(),
                samples.as_ptr(),
                FRAME_SAMPLES_PER_CHANNEL,
                packet.as_mut_ptr(),
                packet_bytes as i32,
            )
        };
        ensure!(
            written >= 0,
            "Could not encode the libopus frame ({written})"
        );
        ensure!(
            written as usize == packet_bytes,
            "Expected a {packet_bytes}-byte Opus packet, got {written} bytes"
        );
        Ok(packet)
    }
}

impl Drop for SpeakerOpusEncoder {
    fn drop(&mut self) {
        // SAFETY: This wrapper owns the allocation from opus_encoder_create
        // and destroys it exactly once while libopus is still loaded.
        unsafe { (self.destroy)(self.state.as_ptr()) };
    }
}
