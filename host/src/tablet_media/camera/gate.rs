use bytes::{Bytes, BytesMut};
use std::time::{Duration, Instant};

const AUD: &[u8] = b"\0\0\0\x01\x09\xf0";
const MAX_UNIT_BYTES: usize = 2 * 1024 * 1024;
const MAX_PARAMETER_BYTES: usize = 32 * 1024;
// Android requests an IDR each second. Recover continuous input if that
// contract fails, instead of leaving a new reader frozen indefinitely.
const RESUME_LIMIT: Duration = Duration::from_secs(2);

#[derive(Default)]
enum Phase {
    #[default]
    Forward,
    Drain,
    Idle,
    Resume { after: u64, until: Instant },
    Unfiltered,
}

#[derive(Default)]
pub(super) struct CameraGate {
    phase: Phase,
    pending: BytesMut,
    offset: u64,
    forwarded: u64,
    searched: usize,
    sps: Option<(u32, Bytes)>,
    pps: Option<(u32, u32, Bytes)>,
    idr: Option<BytesMut>,
}

enum Nal {
    Sps(u32),
    Pps { id: u32, sps: u32 },
    Slice { first: bool, idr: bool, pps: u32 },
    Other,
}

impl CameraGate {
    pub(super) fn usable(&self) -> bool {
        !matches!(self.phase, Phase::Unfiltered)
    }

    pub(super) fn readers(&mut self, active: bool) {
        self.phase = match self.phase {
            Phase::Forward if !active && self.parameters().is_some() => Phase::Drain,
            Phase::Drain if active => Phase::Forward,
            Phase::Idle if active => Phase::Resume {
                after: self.end(),
                until: Instant::now() + RESUME_LIMIT,
            },
            Phase::Resume { .. } if !active => {
                self.idr = None;
                Phase::Idle
            }
            _ => return,
        };
    }

    pub(super) fn unfiltered(&mut self) -> Vec<Bytes> {
        self.phase = Phase::Unfiltered;
        self.idr = None;
        let mut output = Vec::new();
        self.forward_pending(&mut output);
        self.pending = BytesMut::new();
        output
    }

    pub(super) fn input(&mut self, data: Bytes) -> Vec<Bytes> {
        if !self.usable() {
            return vec![data];
        }
        let mut output = Vec::new();
        if matches!(self.phase, Phase::Resume { until, .. } if Instant::now() >= until) {
            output.extend(self.unfiltered());
            output.push(data);
            return output;
        }
        // Keep the normal path byte-for-byte identical, with no delay at
        // WebSocket or NAL boundaries while a reader is already watching.
        if matches!(self.phase, Phase::Forward) {
            self.forward_pending(&mut output);
            self.forwarded = self.end() + data.len() as u64;
            output.push(data.clone());
        }
        self.pending.extend_from_slice(&data);
        loop {
            let next = match self.next_nal() {
                Ok(Some(next)) => next,
                Ok(None) => break,
                Err(()) => {
                    output.extend(self.unfiltered());
                    return output;
                }
            };
            let (length, kind) = next;
            let position = self.offset;
            self.boundary(picture_boundary(&self.pending[..length]), position, &mut output);
            let nal = self.pending.split_to(length).freeze();
            self.offset += length as u64;
            self.searched = 0;
            match kind {
                Nal::Sps(id) => self.sps = Some((id, nal.clone())),
                Nal::Pps { id, sps } => self.pps = Some((id, sps, nal.clone())),
                _ => {}
            }
            match self.phase {
                Phase::Forward | Phase::Drain => {
                    self.forward(nal, position, &mut output);
                }
                Phase::Resume { after, .. } => {
                    if self.idr.is_none() && position >= after {
                        if let Nal::Slice { first: true, idr: true, pps } = kind {
                            if let Some((id, sps, parameter)) = self.parameters() {
                                if id == pps {
                                    let mut idr = BytesMut::new();
                                    idr.extend_from_slice(sps);
                                    idr.extend_from_slice(parameter);
                                    self.idr = Some(idr);
                                }
                            }
                        }
                    }
                    if let Some(idr) = &mut self.idr {
                        if idr.len() + nal.len() > MAX_UNIT_BYTES {
                            self.forward(nal, position, &mut output);
                            output.extend(self.unfiltered());
                            return output;
                        }
                        idr.extend_from_slice(&nal);
                    }
                }
                _ => {}
            }
        }
        if self.pending.len() > MAX_UNIT_BYTES {
            output.extend(self.unfiltered());
            return output;
        }
        // The next NAL's header can prove the previous picture is complete
        // before the next NAL itself finishes arriving.
        self.boundary(picture_boundary(&self.pending), self.offset, &mut output);
        if matches!(self.phase, Phase::Forward) {
            self.forward_pending(&mut output);
        }
        output
    }

    fn end(&self) -> u64 {
        self.offset + self.pending.len() as u64
    }

    fn parameters(&self) -> Option<(u32, &Bytes, &Bytes)> {
        let (sps_id, sps) = self.sps.as_ref()?;
        let (pps_id, referenced_sps, pps) = self.pps.as_ref()?;
        (*sps_id == *referenced_sps).then_some((*pps_id, sps, pps))
    }

    fn boundary(&mut self, at_boundary: bool, position: u64, output: &mut Vec<Bytes>) {
        if !at_boundary {
            return;
        }
        if matches!(self.phase, Phase::Drain) && position >= self.forwarded {
            output.push(Bytes::from_static(AUD));
            self.phase = Phase::Idle;
        } else if let Some(idr) = self.idr.take() {
            output.push(idr.freeze());
            self.forwarded = position;
            self.phase = Phase::Forward;
        }
    }

    fn forward(&mut self, nal: Bytes, position: u64, output: &mut Vec<Bytes>) {
        let start = self.forwarded.saturating_sub(position).min(nal.len() as u64) as usize;
        if start < nal.len() {
            self.forwarded = position + nal.len() as u64;
            output.push(nal.slice(start..));
        }
    }

    fn forward_pending(&mut self, output: &mut Vec<Bytes>) {
        let end = self.end();
        if self.forwarded < end {
            let start = self.forwarded.saturating_sub(self.offset) as usize;
            output.push(Bytes::copy_from_slice(&self.pending[start..]));
            self.forwarded = end;
        }
    }

    fn next_nal(&mut self) -> Result<Option<(usize, Nal)>, ()> {
        let Some(prefix) = prefix_len(&self.pending) else {
            return if self.pending.len() <= 3 && self.pending.iter().all(|&b| b == 0) {
                Ok(None)
            } else {
                Err(())
            };
        };
        let start = self.searched.max(prefix);
        let Some(relative) = memchr::memmem::find(&self.pending[start..], b"\0\0\x01") else {
            self.searched = self.pending.len().saturating_sub(2).max(prefix);
            return Ok(None);
        };
        let next = start + relative;
        let end = next - usize::from(next > prefix && self.pending[next - 1] == 0);
        let nal = self.pending.get(prefix..end).ok_or(())?;
        let header = *nal.first().ok_or(())?;
        if header & 0x80 != 0 || end > MAX_UNIT_BYTES {
            return Err(());
        }
        let payload = &nal[1..];
        let kind = match header & 0x1f {
            1 | 5 => {
                let [first_mb, slice_type, pps] = unsigned_values(payload).ok_or(())?;
                // This persistent decoder drain is qualified for no B pictures.
                if slice_type > 9 || slice_type % 5 == 1 {
                    return Err(());
                }
                Nal::Slice { first: first_mb == 0, idr: header & 0x1f == 5, pps }
            }
            7 if end <= MAX_PARAMETER_BYTES => {
                let [id] = unsigned_values(payload.get(3..).ok_or(())?).ok_or(())?;
                Nal::Sps(id)
            }
            8 if end <= MAX_PARAMETER_BYTES => {
                let [id, sps] = unsigned_values(payload).ok_or(())?;
                Nal::Pps { id, sps }
            }
            6 | 9..=12 => Nal::Other,
            _ => return Err(()),
        };
        Ok(Some((end, kind)))
    }
}

fn prefix_len(data: &[u8]) -> Option<usize> {
    if data.starts_with(b"\0\0\0\x01") {
        Some(4)
    } else {
        data.starts_with(b"\0\0\x01").then_some(3)
    }
}

fn picture_boundary(data: &[u8]) -> bool {
    let Some(nal) = prefix_len(data).map(|len| &data[len..]) else { return false };
    match nal.first().map(|b| b & 0x9f) {
        Some(7..=9) => true,
        // The first Exp-Golomb value, first_mb_in_slice, is zero iff its
        // first RBSP bit is set. Header availability suffices for this boundary.
        Some(1 | 5) => nal.get(1).is_some_and(|b| b & 0x80 != 0),
        _ => false,
    }
}

fn unsigned_values<const N: usize>(data: &[u8]) -> Option<[u32; N]> {
    // All queried fields are at the start of RBSP. Bound work even on a
    // malformed stream, while removing H.264 emulation-prevention bytes.
    let mut rbsp = [0; 32];
    let mut len = 0;
    let mut zeroes = 0;
    for &byte in data.iter().take(32) {
        if byte == 3 && zeroes >= 2 {
            zeroes = 0;
            continue;
        }
        zeroes = if byte == 0 { zeroes + 1 } else { 0 };
        rbsp[len] = byte;
        len += 1;
    }
    let mut cursor = 0;
    let mut bit = || {
        let value = rbsp[..len].get(cursor / 8)? >> (7 - cursor % 8) & 1;
        cursor += 1;
        Some(u32::from(value))
    };
    let mut result = [0; N];
    for number in &mut result {
        let mut leading = 0;
        while bit()? == 0 {
            leading += 1;
            if leading >= 31 {
                return None;
            }
        }
        let mut value = 1u32;
        for _ in 0..leading {
            value = (value << 1) | bit()?;
        }
        *number = value - 1;
    }
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SPS: &[u8] = b"\0\0\0\x01\x67\x42\x00\x1e\x80";
    const PPS: &[u8] = b"\0\0\x01\x68\xce";
    const DELTA: &[u8] = b"\0\0\x01\x41\xe0\xa1"; // first_mb=0, type=P
    const OLD_IDR: &[u8] = b"\0\0\0\x01\x65\xb8\xa2";
    const IDR: &[u8] = b"\0\0\0\x01\x65\xb8\xa3"; // first_mb=0, type=I
    const IDR_SECOND: &[u8] = b"\0\0\x01\x65\x4e\xa4"; // first_mb=1, type=I
    const B_FRAME: &[u8] = b"\0\0\x01\x41\xa8\xa5"; // first_mb=0, type=B

    fn send(gate: &mut CameraGate, input: &[u8]) -> Vec<u8> {
        gate.input(Bytes::copy_from_slice(input)).concat()
    }

    fn prime(gate: &mut CameraGate) {
        let input = [SPS, PPS, OLD_IDR, DELTA].concat();
        for piece in input.chunks(2) {
            assert_eq!(send(gate, piece), piece);
        }
    }

    #[test]
    fn idle_drains_at_an_access_unit_boundary_then_skips_bytes() {
        let mut gate = CameraGate::default();
        prime(&mut gate);
        gate.readers(false);
        assert!(send(&mut gate, &[0x8e, 0, 0]).is_empty()); // finish the already forwarded delta
        assert_eq!(send(&mut gate, &IDR[2..]), [&[0x8e][..], AUD].concat());
        assert!(send(&mut gate, DELTA).is_empty());
    }

    #[test]
    fn waking_ignores_already_started_idr_and_preserves_every_fresh_slice() {
        let mut gate = CameraGate::default();
        prime(&mut gate);
        gate.readers(false);
        assert_eq!(send(&mut gate, OLD_IDR), AUD); // the input caret is mid-keyframe
        gate.readers(true);
        assert!(send(&mut gate, DELTA).is_empty());
        assert!(send(&mut gate, &IDR[..2]).is_empty());
        assert!(send(&mut gate, &IDR[2..]).is_empty());
        assert!(send(&mut gate, IDR_SECOND).is_empty());
        assert_eq!(send(&mut gate, DELTA), [SPS, PPS, IDR, IDR_SECOND, DELTA].concat());
    }

    #[test]
    fn unsupported_stream_keeps_original_fragments() {
        let mut gate = CameraGate::default();
        let other_framing = b"\0\0\0\x02\x67\x80";
        assert_eq!(send(&mut gate, other_framing), other_framing);
        gate.readers(false);
        assert_eq!(send(&mut gate, DELTA), DELTA);
    }

    #[test]
    fn a_stream_with_b_pictures_stays_continuous() {
        let mut gate = CameraGate::default();
        prime(&mut gate);
        assert_eq!(send(&mut gate, B_FRAME), B_FRAME);
        assert_eq!(send(&mut gate, DELTA), DELTA);
        gate.readers(false);
        assert_eq!(send(&mut gate, IDR), IDR);
    }
}
