use anyhow::{bail, Result};
use bytes::{Bytes, BytesMut};
use std::{collections::BTreeMap, time::{Duration, Instant}};

const AUD: &[u8] = b"\0\0\0\x01\x09\xf0";
const MAX_UNIT_BYTES: usize = 2 * 1024 * 1024;
const MAX_PARAMETER_BYTES: usize = 32 * 1024;
const MAX_PARAMETER_CACHE_BYTES: usize = 64 * 1024;
// Android requests an IDR each second in source time. An unusually slow
// resume disables future pauses but still rejoins only at a complete IDR.
const RESUME_LIMIT: Duration = Duration::from_secs(4);

#[derive(Default)]
enum Phase {
    #[default]
    Forward,
    Drain,
    Idle,
    Resume { after: u64, until: Instant, continuous: bool },
    Unfiltered,
}

#[derive(Default)]
pub(super) struct CameraGate {
    phase: Phase,
    pending: BytesMut,
    offset: u64,
    forwarded: u64,
    searched: usize,
    parameters: Parameters,
    matched_idr: bool,
    idr: Option<Keyframe>,
    signalled_wake: bool,
}

#[derive(Default)]
struct Parameters {
    sps: BTreeMap<u32, Bytes>,
    pps: BTreeMap<u32, (u32, Bytes)>,
    bytes: usize,
}

impl Parameters {
    fn has_pps(&self, id: u32) -> bool {
        self.pps.get(&id).is_some_and(|(sps, _)| self.sps.contains_key(sps))
    }

    fn snapshot(&self) -> BytesMut {
        let mut data = BytesMut::with_capacity(self.bytes);
        // Replay sets learned while idle as well as the current IDR's pair.
        // Another picture can switch IDs without sending the sets again.
        for sps in self.sps.values() {
            data.extend_from_slice(sps);
        }
        for (sps, pps) in self.pps.values() {
            if self.sps.contains_key(sps) {
                data.extend_from_slice(pps);
            }
        }
        data
    }

    fn remember(&mut self, kind: &Nal, nal: &[u8]) -> bool {
        let previous = match kind {
            Nal::Sps(id) => self.sps.get(id),
            Nal::Pps { id, .. } => self.pps.get(id).map(|(_, pps)| pps),
            _ => return true,
        };
        let total = self.bytes - previous.map_or(0, Bytes::len) + nal.len();
        if total > MAX_PARAMETER_CACHE_BYTES {
            return false;
        }
        // Retain only the parameter NAL, never the backing allocation of
        // the potentially much larger input chunk.
        let bytes = Bytes::copy_from_slice(nal);
        match *kind {
            Nal::Sps(id) => { self.sps.insert(id, bytes); }
            Nal::Pps { id, sps } => { self.pps.insert(id, (sps, bytes)); }
            _ => unreachable!(),
        }
        self.bytes = total;
        true
    }
}

struct Keyframe {
    pps: u32,
    bytes: BytesMut,
}

enum Nal {
    Sps(u32),
    Pps { id: u32, sps: u32 },
    Slice { first: bool, idr: bool, b_picture: bool, pps: u32 },
    Other,
}

impl CameraGate {
    pub(super) fn usable(&self) -> bool {
        !matches!(self.phase, Phase::Unfiltered)
    }

    pub(super) fn readers(&mut self, active: bool) -> bool {
        let reader_woke = active && matches!(self.phase, Phase::Idle) && !self.signalled_wake;
        self.phase = match self.phase {
            Phase::Forward if !active && self.matched_idr => Phase::Drain,
            Phase::Drain if active => Phase::Forward,
            Phase::Idle if active => Phase::Resume {
                after: self.end(),
                until: Instant::now() + RESUME_LIMIT,
                continuous: false,
            },
            Phase::Resume { continuous: false, .. } if !active => {
                self.idr = None;
                Phase::Idle
            }
            _ => return false,
        };
        self.signalled_wake |= reader_woke;
        reader_woke
    }

    pub(super) fn fallback(&mut self) -> Vec<Bytes> {
        self.fallback_after(self.end())
    }

    fn fallback_after(&mut self, after: u64) -> Vec<Bytes> {
        match &mut self.phase {
            Phase::Idle => {
                self.phase = Phase::Resume {
                    after,
                    until: Instant::now() + RESUME_LIMIT,
                    continuous: true,
                };
                Vec::new()
            }
            Phase::Resume { continuous, .. } => {
                *continuous = true;
                Vec::new()
            }
            _ => {
                let mut output = Vec::new();
                self.forward_unfiltered(&mut output);
                output
            }
        }
    }

    fn forward_unfiltered(&mut self, output: &mut Vec<Bytes>) {
        self.phase = Phase::Unfiltered;
        self.forward_pending(output);
        self.pending = BytesMut::new();
        self.parameters = Parameters::default();
    }

    fn needs_keyframe(&self) -> bool {
        matches!(self.phase, Phase::Idle | Phase::Resume { .. })
    }

    pub(super) fn input(&mut self, data: Bytes) -> Result<Vec<Bytes>> {
        if !self.usable() {
            return Ok(vec![data]);
        }
        let mut output = Vec::new();
        if let Phase::Resume { until, continuous, .. } = &mut self.phase {
            if Instant::now() >= *until {
                *continuous = true;
            }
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
                    if self.needs_keyframe() {
                        bail!("Unexpected camera stream after the idle pause");
                    }
                    self.forward_unfiltered(&mut output);
                    return Ok(output);
                }
            };
            let (length, kind) = next;
            let position = self.offset;
            if !self.parameters.remember(&kind, &self.pending[..length]) {
                if self.needs_keyframe() {
                    bail!("Camera parameter sets exceeded the buffer limit after the idle pause");
                }
                self.forward_unfiltered(&mut output);
                return Ok(output);
            }
            if let Nal::Slice { first: true, idr: true, pps, .. } = kind {
                self.matched_idr |= self.parameters.has_pps(pps);
            }
            if matches!(kind, Nal::Slice { b_picture: true, .. }) {
                // Older streams can keep continuous delivery. Once a gap
                // exists, only a new complete keyframe can rejoin it safely.
                output.extend(self.fallback_after(position + length as u64));
                if !self.usable() {
                    return Ok(output);
                }
            }
            self.boundary(picture_boundary(&self.pending[..length]), position, &mut output);
            if !self.usable() {
                self.forward_unfiltered(&mut output);
                return Ok(output);
            }
            let nal = self.pending.split_to(length).freeze();
            self.offset += length as u64;
            self.searched = 0;
            match self.phase {
                Phase::Forward | Phase::Drain => {
                    self.forward(nal, position, &mut output);
                }
                Phase::Resume { after, .. } => {
                    if self.idr.is_none() && position >= after {
                        if let Nal::Slice { first: true, idr: true, pps, .. } = kind {
                            if !self.parameters.has_pps(pps) {
                                bail!("Camera keyframe references unavailable parameter sets after the idle pause");
                            }
                            self.idr = Some(Keyframe { pps, bytes: self.parameters.snapshot() });
                        }
                    }
                    if let Some(idr) = &mut self.idr {
                        if let Nal::Slice { idr: slice_is_idr, pps, .. } = kind {
                            if !slice_is_idr || pps != idr.pps {
                                bail!("Camera keyframe slices changed before the access unit ended");
                            }
                        }
                        if idr.bytes.len() + nal.len() > MAX_UNIT_BYTES {
                            bail!("Camera keyframe exceeded the buffer limit after the idle pause");
                        }
                        idr.bytes.extend_from_slice(&nal);
                    }
                }
                _ => {}
            }
        }
        if self.pending.len() > MAX_UNIT_BYTES {
            if self.needs_keyframe() {
                bail!("Encoded camera unit exceeded the buffer limit after the idle pause");
            }
            self.forward_unfiltered(&mut output);
            return Ok(output);
        }
        // The next NAL's header can prove the previous picture is complete
        // before the next NAL itself finishes arriving.
        self.boundary(picture_boundary(&self.pending), self.offset, &mut output);
        if !self.usable() {
            self.forward_unfiltered(&mut output);
        } else if matches!(self.phase, Phase::Forward) {
            self.forward_pending(&mut output);
        }
        Ok(output)
    }

    fn end(&self) -> u64 {
        self.offset + self.pending.len() as u64
    }

    fn boundary(&mut self, at_boundary: bool, position: u64, output: &mut Vec<Bytes>) {
        if !at_boundary {
            return;
        }
        if matches!(self.phase, Phase::Drain) && position >= self.forwarded {
            output.push(Bytes::from_static(AUD));
            self.phase = Phase::Idle;
            self.signalled_wake = false;
        } else if let Some(idr) = self.idr.take() {
            output.push(idr.bytes.freeze());
            self.forwarded = position;
            self.phase = if matches!(self.phase, Phase::Resume { continuous: true, .. }) {
                Phase::Unfiltered
            } else {
                Phase::Forward
            };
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
                let idr = header & 0x1f == 5;
                if pps > 255 || slice_type > 9 || (idr && !matches!(slice_type % 5, 2 | 4)) {
                    return Err(());
                }
                Nal::Slice { first: first_mb == 0, idr, b_picture: slice_type % 5 == 1, pps }
            }
            7 if end <= MAX_PARAMETER_BYTES => {
                let [id] = unsigned_values(payload.get(3..).ok_or(())?).ok_or(())?;
                if id > 31 {
                    return Err(());
                }
                Nal::Sps(id)
            }
            8 if end <= MAX_PARAMETER_BYTES => {
                let [id, sps] = unsigned_values(payload).ok_or(())?;
                if id > 255 || sps > 31 {
                    return Err(());
                }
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
        gate.input(Bytes::copy_from_slice(input)).unwrap().concat()
    }

    fn prime(gate: &mut CameraGate) {
        let input = [SPS, PPS, OLD_IDR, DELTA].concat();
        for piece in input.chunks(2) {
            assert_eq!(send(gate, piece), piece);
        }
    }

    #[test]
    fn sync_signal_requires_a_real_reader_after_an_idle_cut() {
        let mut gate = CameraGate::default();
        assert!(!gate.readers(true));
        prime(&mut gate);
        assert!(!gate.readers(false));
        assert!(!gate.readers(true)); // Reader returned before any bytes were skipped.
        assert!(!gate.readers(false));
        assert_eq!(send(&mut gate, OLD_IDR), AUD);
        assert!(gate.readers(true));
        assert!(!gate.readers(true));
        assert!(!gate.readers(false));
        assert!(!gate.readers(true)); // Same gap, no new independent picture yet.
        assert!(send(&mut gate, IDR).is_empty());
        assert_eq!(send(&mut gate, DELTA), [SPS, PPS, IDR, DELTA].concat());
        assert!(!gate.readers(false));
        assert_eq!(send(&mut gate, OLD_IDR), AUD);
        assert!(gate.readers(true)); // A separate, now qualified gap.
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

    #[test]
    fn reader_event_failure_after_drop_waits_for_a_complete_keyframe() {
        let mut gate = CameraGate::default();
        prime(&mut gate);
        gate.readers(false);
        assert_eq!(send(&mut gate, OLD_IDR), AUD);
        assert!(send(&mut gate, DELTA).is_empty());
        assert!(gate.fallback().is_empty());
        assert!(send(&mut gate, DELTA).is_empty());
        assert!(send(&mut gate, IDR).is_empty());
        assert!(send(&mut gate, IDR_SECOND).is_empty());
        assert_eq!(send(&mut gate, DELTA), [SPS, PPS, IDR, IDR_SECOND, DELTA].concat());
        gate.readers(false);
        assert_eq!(send(&mut gate, DELTA), DELTA);
    }

    #[test]
    fn late_b_picture_does_not_replay_a_dependent_slice_after_drop() {
        let mut gate = CameraGate::default();
        prime(&mut gate);
        gate.readers(false);
        assert_eq!(send(&mut gate, OLD_IDR), AUD);
        assert!(send(&mut gate, B_FRAME).is_empty());
        assert!(send(&mut gate, DELTA).is_empty());
        assert!(send(&mut gate, DELTA).is_empty());
        assert!(send(&mut gate, IDR).is_empty());
        assert_eq!(send(&mut gate, DELTA), [SPS, PPS, IDR, DELTA].concat());
    }

    #[test]
    fn malformed_recovery_never_replays_a_partial_stream() {
        let mut gate = CameraGate::default();
        prime(&mut gate);
        gate.readers(false);
        assert_eq!(send(&mut gate, OLD_IDR), AUD);
        let invalid = b"\0\0\x01\x82\x80";
        assert!(gate.input(Bytes::from([invalid.as_slice(), DELTA].concat())).is_err());
    }

    #[test]
    fn slow_delivery_still_rejoins_at_the_next_matching_idr() {
        let mut gate = CameraGate::default();
        prime(&mut gate);
        gate.readers(false);
        assert_eq!(send(&mut gate, OLD_IDR), AUD);
        gate.readers(true);
        match &mut gate.phase {
            Phase::Resume { until, .. } => *until = Instant::now() - Duration::from_secs(1),
            _ => panic!("a reader started after dropping pictures"),
        }
        assert!(send(&mut gate, DELTA).is_empty());
        assert!(send(&mut gate, IDR).is_empty());
        assert!(send(&mut gate, IDR_SECOND).is_empty());
        assert_eq!(send(&mut gate, DELTA), [SPS, PPS, IDR, IDR_SECOND, DELTA].concat());
        gate.readers(false);
        assert_eq!(send(&mut gate, DELTA), DELTA);
    }

    #[test]
    fn a_partial_slice_for_another_parameter_set_cannot_finish_the_keyframe() {
        let mut gate = CameraGate::default();
        prime(&mut gate);
        gate.readers(false);
        assert_eq!(send(&mut gate, OLD_IDR), AUD);
        gate.readers(true);
        assert!(send(&mut gate, IDR).is_empty());
        // first_mb=1, type=I, pps=1, unlike the first slice's PPS 0.
        assert!(send(&mut gate, b"\0\0\x01\x65\x4d\x00\x80").is_empty());
        assert!(gate.input(Bytes::from_static(DELTA)).is_err());
    }

    #[test]
    fn rejoin_preserves_an_idle_learned_pps_for_later_pictures() {
        let pps1 = b"\0\0\x01\x68\x58"; // PPS 1 still points to SPS 0.
        for add_before_pause in [true, false] {
            let mut gate = CameraGate::default();
            if add_before_pause {
                let input = [SPS, PPS, pps1.as_slice(), OLD_IDR, DELTA].concat();
                assert_eq!(send(&mut gate, &input), input);
            } else {
                prime(&mut gate);
            }
            gate.readers(false);
            assert_eq!(send(&mut gate, OLD_IDR), AUD);
            if !add_before_pause {
                assert!(send(&mut gate, pps1).is_empty());
                assert!(send(&mut gate, DELTA).is_empty());
            }
            gate.readers(true);
            assert!(send(&mut gate, IDR).is_empty());
            assert_eq!(send(&mut gate, DELTA), [SPS, PPS, pps1.as_slice(), IDR, DELTA].concat());
            let pps1_idr = b"\0\0\0\x01\x65\xb4\xa7";
            assert_eq!(send(&mut gate, pps1_idr), pps1_idr);
        }
    }
}
