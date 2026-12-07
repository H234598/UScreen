//! Runtime EDID generation (port of scripts/gen-edid.py).
//! Lets the virtual display match any tablet resolution without shipping
//! pre-baked EDID binaries.

use anyhow::{Context, Result};
use std::path::PathBuf;

fn encode_manufacturer_id(s: &[u8; 3]) -> (u8, u8) {
    let c1 = (s[0] - b'A' + 1) as u16;
    let c2 = (s[1] - b'A' + 1) as u16;
    let c3 = (s[2] - b'A' + 1) as u16;
    let byte8 = ((c1 & 0x1F) << 2) | ((c2 >> 3) & 0x03);
    let byte9 = ((c2 & 0x07) << 5) | (c3 & 0x1F);
    (byte8 as u8, byte9 as u8)
}

/// Physical size assumed when the tablet has not reported its own, in mm.
/// Roughly a 14.6" 16:10 panel.
pub const DEFAULT_WIDTH_MM: u32 = 310;
pub const DEFAULT_HEIGHT_MM: u32 = 194;
const BLOCK_BYTES: usize = 128;
const TIMING_BYTES: usize = 18;
// Cinnamon's XRandR reader requests 400 bytes and requires complete 128-byte
// blocks. Keep the monitor identity readable using two extension blocks.
const MAX_ALTERNATE_TIMINGS: usize = 1 + 2 * 6;
const H_BLANK: u32 = 160;
const V_BLANK: u32 = 38;

/// Greatest integer refresh whose rounded clock fits in the EDID base block.
pub fn max_refresh(width: u32, height: u32) -> u32 {
    let pixels = (u64::from(width) + u64::from(H_BLANK))
        .saturating_mul(u64::from(height) + u64::from(V_BLANK));
    (((u64::from(u16::MAX) * 10_000 + 4_999) / pixels) as u32)
        .clamp(1, crate::config::MAX_FPS)
}

fn detailed_timing(width: u32, height: u32, refresh: u32, width_mm: u32, height_mm: u32)
    -> [u8; TIMING_BYTES]
{
    let mut timing = [0; TIMING_BYTES];
    let clock = (((u64::from(width) + u64::from(H_BLANK)) *
        (u64::from(height) + u64::from(V_BLANK)) * u64::from(refresh) + 5000) / 10000)
        .min(u64::from(u16::MAX)) as u16;
    timing[..2].copy_from_slice(&clock.to_le_bytes());
    timing[2] = width as u8;
    timing[3] = H_BLANK as u8;
    timing[4] = ((width >> 8) << 4 | H_BLANK >> 8) as u8;
    timing[5] = height as u8;
    timing[6] = V_BLANK as u8;
    timing[7] = ((height >> 8) << 4 | V_BLANK >> 8) as u8;
    timing[8] = 48; // horizontal front porch
    timing[9] = 32; // horizontal sync width
    timing[10] = (3 << 4) | 10; // vertical front porch and sync width
    timing[12] = width_mm as u8;
    timing[13] = height_mm as u8;
    timing[14] = (((width_mm >> 8) & 15) << 4 | ((height_mm >> 8) & 15)) as u8;
    timing[17] = 0x1e; // non-interlaced, digital separate sync, positive polarities
    timing
}

fn checksum(block: &mut [u8]) {
    block[BLOCK_BYTES - 1] = block[..BLOCK_BYTES - 1]
        .iter().fold(0u8, |sum, &byte| sum.wrapping_add(byte)).wrapping_neg();
}

fn alternate_timings(width: u32, height: u32, panel_refresh: u32) -> Vec<(u32, u32, u32)> {
    let preferred = panel_refresh.min(max_refresh(width, height));
    let scaled = ((width * 3 / 4) & !1, (height * 3 / 4) & !1);
    let sizes = [
        (1920, 1200), (1920, 1080), (1280, 800), (1280, 720), (1024, 600), (800, 600),
        ((width / 2) & !1, (height / 2) & !1),
    ];
    let mut timings = Vec::with_capacity(MAX_ALTERNATE_TIMINGS);
    let mut add = |(w, h), hz| {
        let mode = (w, h, hz);
        if timings.len() < MAX_ALTERNATE_TIMINGS
            && (320..=width).contains(&w) && (200..=height).contains(&h)
            && (24..=panel_refresh.min(max_refresh(w, h))).contains(&hz)
            && (h + V_BLANK) * hz >= 15_000
            && mode != (width, height, preferred) && !timings.contains(&mode)
        {
            timings.push(mode);
        }
    };
    for hz in [30, 50, 60, 75, 90] {
        add((width, height), hz);
    }
    for hz in [60, 90, panel_refresh.min(max_refresh(scaled.0, scaled.1)), 30] {
        add(scaled, hz);
    }
    for (w, h) in sizes {
        add((w, h), 60.min(panel_refresh).min(max_refresh(w, h)));
    }
    for hz in [24, 100] {
        add((width, height), hz);
    }
    timings
}

pub(crate) fn advertises_mode(edid: &[u8], width: u16, height: u16, rate: Option<f64>) -> bool {
    let matching = |timing: &[u8]| {
        let clock = u16::from_le_bytes([timing[0], timing[1]]);
        if clock == 0 {
            return false;
        }
        let active = |i: usize| u16::from(timing[i]) | (u16::from(timing[i + 2] & 0xf0) << 4);
        let blank = |i: usize| u16::from(timing[i + 1]) | (u16::from(timing[i + 2] & 0x0f) << 8);
        let (w, h) = (active(2), active(5));
        (w, h) == (width, height) && rate.is_none_or(|rate| {
            let actual = f64::from(clock) * 10_000.0 / (f64::from(w + blank(2)) * f64::from(h + blank(5)));
            (rate - actual).abs() < 0.05
        })
    };
    edid.get(54..126).is_some_and(|base| {
        base.chunks_exact(TIMING_BYTES).any(matching)
            || edid.get(BLOCK_BYTES..).is_some_and(|extensions| {
                extensions.chunks_exact(BLOCK_BYTES)
                    .filter(|extension| extension[0] == 0x02 && (4..=109).contains(&extension[2]))
                    .any(|extension| extension[usize::from(extension[2])..127]
                        .chunks_exact(TIMING_BYTES).any(matching))
            })
    })
}

/// Build an EDID with a preferred tablet mode and selectable alternatives.
///
/// `width_mm`/`height_mm` are the panel's real physical size. They matter more
/// than they look: the compositor derives DPI from them, and that is what KDE
/// uses to pick a default scale factor. A wrong size means the desktop comes up
/// at the wrong scale on every fresh connection.
pub fn make_edid_sized(
    width: u32,
    height: u32,
    refresh: u32,
    width_mm: u32,
    height_mm: u32,
    instance: u32,
) -> Vec<u8> {
    let preferred = refresh.min(max_refresh(width, height));
    let alternatives = alternate_timings(width, height, refresh);
    let mut edid = vec![0u8; BLOCK_BYTES];

    // Header
    edid[0..8].copy_from_slice(&[0x00, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x00]);

    // Manufacturer ID (USC = UScreen)
    let (b8, b9) = encode_manufacturer_id(b"USC");
    edid[8] = b8;
    edid[9] = b9;

    // Product code / serial
    edid[10] = 0x01;
    edid[12..16].copy_from_slice(&(instance + 1).to_le_bytes());

    edid[16] = 0; // week
    edid[17] = 34; // year (2024-1990)
    edid[18] = 1; // version
    edid[19] = 4; // revision

    edid[20] = 0xA5; // Digital, 8 bpc, DVI
    edid[21] = (width_mm / 10).clamp(1, 255) as u8; // max image size, cm
    edid[22] = (height_mm / 10).clamp(1, 255) as u8;
    edid[23] = 0x78; // gamma 2.2
    edid[24] = 0xEE; // RGB, DPMS

    // Chromaticity (sRGB). Bytes 25..=34 inclusive — ten of them; the previous
    // nine-byte copy left the last one zeroed.
    edid[25..35].copy_from_slice(&[
        0xEE, 0x91, 0xA3, 0x54, 0x4C, 0x99, 0x26, 0x0F, 0x50, 0x54,
    ]);

    // No established timings; standard timings unused
    for i in 0..8 {
        edid[38 + i * 2] = 0x01;
        edid[39 + i * 2] = 0x01;
    }

    // === DTD 1 (bytes 54-71) ===
    let first = detailed_timing(width, height, preferred, width_mm, height_mm);
    edid[54..72].copy_from_slice(&first);
    let mut max_clock = u16::from_le_bytes([first[0], first[1]]);

    // === Monitor name descriptor (bytes 90-107) ===
    let i = 90;
    edid[i + 3] = 0xFC;
    let name = b"UScreen\n     ";
    edid[i + 5..i + 5 + 13].copy_from_slice(&name[..13]);

    // === Range limits descriptor (bytes 108-125) ===
    let i = 108;
    edid[i + 3] = 0xFD;
    edid[i + 5] = 23; // min V rate Hz
    edid[i + 6] = 145; // max V rate Hz
    edid[i + 7] = 15; // min H rate kHz
    edid[i + 8] = 255; // max H rate kHz
    edid[i + 10] = 0x01; // range limits only
    edid[i + 11..i + 18].copy_from_slice(b"\x0A      ");

    let mut alternatives = alternatives.as_slice();
    if let Some((&(w, h, hz), rest)) = alternatives.split_first() {
        let timing = detailed_timing(w, h, hz, width_mm, height_mm);
        edid[72..90].copy_from_slice(&timing);
        max_clock = max_clock.max(u16::from_le_bytes([timing[0], timing[1]]));
        alternatives = rest;
    }
    // CTA-861 extensions hold six detailed timings per block. The preferred
    // mode and the monitor identity remain in the base block.
    for modes in alternatives.chunks(6) {
        let mut extension = [0; BLOCK_BYTES];
        extension[..3].copy_from_slice(&[0x02, 0x03, 0x04]);
        for (index, &(w, h, hz)) in modes.iter().enumerate() {
            let timing = detailed_timing(w, h, hz, width_mm, height_mm);
            let start = 4 + index * TIMING_BYTES;
            extension[start..start + TIMING_BYTES].copy_from_slice(&timing);
            max_clock = max_clock.max(u16::from_le_bytes([timing[0], timing[1]]));
        }
        checksum(&mut extension);
        edid.extend_from_slice(&extension);
    }
    edid[126] = (edid.len() / BLOCK_BYTES - 1) as u8;
    edid[i + 9] = u32::from(max_clock).div_ceil(1000) as u8; // 10 MHz units
    checksum(&mut edid[..BLOCK_BYTES]);

    edid
}

/// Build an EDID at the default physical size.
#[cfg(test)]
pub fn make_edid(width: u32, height: u32, refresh: u32) -> Vec<u8> {
    make_edid_sized(width, height, refresh, DEFAULT_WIDTH_MM, DEFAULT_HEIGHT_MM, 0)
}

/// Bumped whenever the generator changes. It is part of the cache filename so
/// that fixing a bug here actually reaches existing installs — without it, a
/// stale file from a previous version would be reused forever.
const EDID_GENERATION: u32 = 5;

/// Write (or reuse) a generated EDID for this mode and return its path.
pub fn ensure_edid_sized(
    width: u32,
    height: u32,
    refresh: u32,
    width_mm: u32,
    height_mm: u32,
    instance: u32,
) -> Result<PathBuf> {
    let home = std::env::var("HOME").unwrap_or_default();
    let dir = PathBuf::from(home).join(".local/share/uscreen/edid");
    std::fs::create_dir_all(&dir).context("create EDID dir")?;
    let path = dir.join(format!(
        "auto-v{}-slot{}-{}x{}@{}-{}x{}mm.bin",
        EDID_GENERATION, instance, width, height, refresh, width_mm, height_mm
    ));
    if !path.exists() {
        // Written next to its final name and renamed into place: a crash
        // or a full disk half-way through would otherwise leave a short
        // file with the right name, and every later start would hand the
        // compositor a truncated EDID and never regenerate it.
        let tmp = path.with_extension("bin.tmp");
        std::fs::write(
            &tmp,
            make_edid_sized(width, height, refresh, width_mm, height_mm, instance),
        )
        .context("write EDID")?;
        std::fs::rename(&tmp, &path).context("place EDID")?;
        tracing::info!(
            "Generated EDID for {}x{}@{} ({}x{}mm) at {:?}",
            width,
            height,
            refresh,
            width_mm,
            height_mm,
            path
        );
    }
    Ok(path)
}

/// Write (or reuse) a generated EDID at the default physical size.
#[allow(dead_code)]
pub fn ensure_edid(width: u32, height: u32, refresh: u32) -> Result<PathBuf> {
    ensure_edid_sized(width, height, refresh, DEFAULT_WIDTH_MM, DEFAULT_HEIGHT_MM, 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn advertised_modes(edid: &[u8]) -> Vec<(u32, u32, u32)> {
        let decode = |dtd: &[u8]| {
            let clock = u32::from(u16::from_le_bytes([dtd[0], dtd[1]]));
            if clock == 0 {
                return None;
            }
            let active = |i: usize| u32::from(dtd[i]) | (u32::from(dtd[i + 2] & 0xf0) << 4);
            let blank = |i: usize| u32::from(dtd[i + 1]) | (u32::from(dtd[i + 2] & 0xf) << 8);
            let (w, h) = (active(2), active(5));
            let pixels = (w + blank(2)) * (h + blank(5));
            Some((w, h, (clock * 10_000 + pixels / 2) / pixels))
        };
        let mut modes: Vec<_> = edid[54..126].chunks_exact(TIMING_BYTES).filter_map(decode).collect();
        for extension in edid[BLOCK_BYTES..].chunks_exact(BLOCK_BYTES) {
            assert_eq!(&extension[..4], &[0x02, 0x03, 0x04, 0]);
            modes.extend(extension[4..127].chunks_exact(TIMING_BYTES).filter_map(decode));
        }
        modes
    }

    #[test]
    fn fits_120_hz_at_pad200_resolution_without_overflowing_larger_modes() {
        assert_eq!(max_refresh(1920, 1200), 120);
        assert_eq!(max_refresh(2960, 1848), 111);
        let pad = make_edid(1920, 1200, 120);
        let clock = u16::from_le_bytes([pad[54], pad[55]]);
        assert_eq!(clock, 30_900);
        let large = make_edid(2960, 1848, 120);
        let clock = u16::from_le_bytes([large[54], large[55]]);
        assert_eq!(clock, 65_316);
    }

    #[test]
    fn detailed_timing_preserves_physical_size() {
        for (width_px, height_px) in [(1536, 960), (2560, 1600), (2960, 1848)] {
            let edid = make_edid(width_px, height_px, 60);
            let width = edid[66] as u32 | ((edid[68] as u32 >> 4) << 8);
            let height = edid[67] as u32 | ((edid[68] as u32 & 15) << 8);
            assert_eq!((width, height), (DEFAULT_WIDTH_MM, DEFAULT_HEIGHT_MM));
        }
    }

    #[test]
    fn edid_checksum_is_valid() {
        for (w, h) in [(2960u32, 1848u32), (2560, 1600), (1920, 1200), (2000, 1200)] {
            let edid = make_edid(w, h, 60);
            assert_eq!(edid.len(), BLOCK_BYTES * (1 + usize::from(edid[126])));
            for block in edid.chunks_exact(BLOCK_BYTES) {
                let sum: u32 = block.iter().map(|&b| b as u32).sum();
                assert_eq!(sum % 256, 0, "checksum for {}x{}", w, h);
            }
            // Decode DTD active size back
            let h_act = edid[56] as u32 | (((edid[58] >> 4) as u32) << 8);
            let v_act = edid[59] as u32 | (((edid[61] >> 4) as u32) << 8);
            assert_eq!((h_act, v_act), (w, h));
        }
    }

    #[test]
    fn tablet_edid_offers_native_and_smaller_modes_at_multiple_rates() {
        let edid = make_edid(1920, 1200, 120);
        assert!(edid.len() <= 384);
        let modes = advertised_modes(&edid);
        assert_eq!(modes[0], (1920, 1200, 120));
        for size in [(1920, 1200), (1440, 900)] {
            for hz in [30, 60, 90, 120] {
                assert_eq!(modes.iter().filter(|&&m| m == (size.0, size.1, hz)).count(), 1);
            }
        }
        assert!(modes.contains(&(1920, 1080, 60)));
        assert!(modes.contains(&(1280, 800, 60)));
        let large = advertised_modes(&make_edid(2960, 1848, 120));
        assert_eq!(large[0], (2960, 1848, 111));
        assert!(large.contains(&(2220, 1386, 120)));
        let limited = advertised_modes(&make_edid(1024, 600, 66));
        assert_eq!(limited[0], (1024, 600, 66));
        assert!(limited.contains(&(800, 600, 60)));
        assert!(limited.iter().all(|&(w, h, hz)| w <= 1024 && h <= 600 && hz <= 66));
    }
    #[test]
    fn identical_tablet_modes_have_distinct_slot_identities() {
        for instance in 0..3 {
            let edid = make_edid_sized(2560, 1600, 60, 227, 142, instance);
            assert_eq!(u32::from_le_bytes(edid[12..16].try_into().unwrap()), instance + 1);
            assert_eq!(edid.iter().map(|&b| b as u32).sum::<u32>() % 256, 0);
        }
    }

}
