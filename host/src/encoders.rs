//! Which video encoders actually work on this machine.
//!
//! `ffmpeg -encoders` lists what ffmpeg was *built* with, which is every
//! hardware encoder under the sun on a distribution build — the AMD laptop
//! in issue #15 had `h264_nvenc` "available" by that test and failed with
//! "Cannot load libcuda.so.1" the moment it was used. The only honest check
//! is to encode a frame. One tiny frame takes well under a second and only
//! happens when the configured encoder is in doubt.

use tracing::{info, warn};

/// In order of preference. NVENC and VAAPI are the two hardware paths this
/// project tunes for; libx264 works everywhere and is what a laptop without
/// either falls back to.
pub const CANDIDATES: [&str; 3] = ["h264_nvenc", "h264_vaapi", "libx264"];

const DEFAULT_VAAPI_DEVICE: &str = "/dev/dri/renderD128";
static AVC_VAAPI_DEVICE: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();
static HEVC_VAAPI_DEVICE: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();

fn vaapi_render_node(encoder: &str) -> (&'static str, &'static tokio::sync::OnceCell<String>) {
    match encoder {
        "hevc_vaapi" => ("hevc_vaapi", &HEVC_VAAPI_DEVICE),
        _ => ("h264_vaapi", &AVC_VAAPI_DEVICE),
    }
}

/// The render node VAAPI encodes on: the configured or auto-picked one once
/// `ensure_vaapi_device` has run, `renderD128` before that.
pub fn vaapi_device(encoder: &str) -> String {
    vaapi_render_node(encoder).1.get().cloned().unwrap_or_else(|| DEFAULT_VAAPI_DEVICE.to_string())
}

/// The nodes worth trying for VAAPI, from `(number, driver)` pairs, in node
/// order. NVIDIA's proprietary driver is left out: its VA-API backend only
/// decodes, so on a hybrid laptop where it owns `renderD128` the Intel or AMD
/// node after it is the one that can encode.
fn order_nodes(mut found: Vec<(u32, String)>) -> Vec<String> {
    found.retain(|(_, driver)| driver != "nvidia");
    found.sort();
    found.into_iter().map(|(n, _)| format!("/dev/dri/renderD{}", n)).collect()
}

/// `(number, driver)` of every render node on the machine.
fn render_drivers() -> Vec<(u32, String)> {
    let Ok(dir) = std::fs::read_dir("/sys/class/drm") else { return Vec::new() };
    dir.flatten()
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            let num = name.strip_prefix("renderD")?.parse::<u32>().ok()?;
            let driver = std::fs::read_link(e.path().join("device/driver"))
                .ok()
                .and_then(|p| p.file_name().map(|f| f.to_string_lossy().into_owned()))
                .unwrap_or_default();
            Some((num, driver))
        })
        .collect()
}

fn render_nodes() -> Vec<String> {
    order_nodes(render_drivers())
}

fn has_nvidia(found: &[(u32, String)]) -> bool {
    found.iter().any(|(_, driver)| driver == "nvidia")
}

/// Whether an NVIDIA GPU with its proprietary driver is in the machine. With
/// VAAPI that usually means encoding happens on a different GPU from the one
/// drawing the desktop.
pub fn nvidia_gpu_present() -> bool {
    has_nvidia(&render_drivers())
}

/// Settle each codec's VAAPI render node once per run: `configured` when it is
/// set, otherwise the first node that encodes a test frame. Falls back to the
/// old default when none does, so the failure still reads the way it used to.
/// Returns true only if this call encoded a frame while selecting the node.
pub async fn ensure_vaapi_device(configured: &str, encoder: &str) -> bool {
    let (encoder, device) = vaapi_render_node(encoder);
    let mut verified = false;
    let verified_during_selection = &mut verified;
    device
        .get_or_init(|| async move {
            if !configured.is_empty() {
                info!(%encoder, "VAAPI device: {} (from the config)", configured);
                return configured.to_string();
            }
            for node in render_nodes() {
                if probe_with(encoder, Some(&node), false).await.is_ok() {
                    if node != DEFAULT_VAAPI_DEVICE {
                        info!(%encoder, "VAAPI device: {} ({} cannot encode here)", node, DEFAULT_VAAPI_DEVICE);
                    }
                    *verified_during_selection = true;
                    return node;
                }
            }
            DEFAULT_VAAPI_DEVICE.to_string()
        }).await;
    verified
}

pub(crate) async fn ensure_configured_vaapi(encoder: &str) {
    if vaapi_render_node(encoder).1.get().is_none() {
        ensure_vaapi_device(&crate::config::FileConfig::load().vaapi_device, encoder).await;
    }
}

/// Extra ffmpeg arguments an encoder needs before it will accept a frame.
fn setup_args(encoder: &str, vaapi_device: &str, ten_bit: bool) -> Vec<String> {
    match encoder {
        "h264_vaapi" | "hevc_vaapi" => vec![
            "-vaapi_device".into(),
            vaapi_device.into(),
            "-vf".into(),
            if ten_bit { "format=p010le,hwupload" } else { "format=nv12,hwupload" }.into(),
        ],
        "hevc_nvenc" if ten_bit => vec!["-vf".into(), "format=p010le".into()],
        _ => vec![],
    }
}

/// Encode one 256x144 frame with `encoder`, bounded to a few seconds.
/// The error is ffmpeg's own last line, which is what a bug report needs —
/// "cannot encode" alone does not say whether the driver, the device node
/// or the ffmpeg build is at fault.
pub async fn probe(encoder: &str) -> Result<(), String> {
    probe_on_device(encoder, None).await
}

pub async fn probe_on_device(encoder: &str, configured: Option<&str>) -> Result<(), String> {
    probe_profile(encoder, configured, false).await
}

pub async fn probe_ten_bit(encoder: &str, configured: Option<&str>) -> Result<(), String> {
    if !matches!(encoder, "hevc_vaapi" | "hevc_nvenc") {
        return Err("Main10 requires the HEVC VAAPI or NVENC encoder".into());
    }
    probe_profile(encoder, configured, true).await
}

async fn probe_profile(encoder: &str, configured: Option<&str>, ten_bit: bool) -> Result<(), String> {
    if encoder.contains("vaapi") && vaapi_render_node(encoder).1.get().is_none() {
        let value = configured.map(str::to_owned)
            .unwrap_or_else(|| crate::config::FileConfig::load().vaapi_device);
        if ensure_vaapi_device(&value, encoder).await && !ten_bit {
            return Ok(());
        }
    }
    probe_with(encoder, configured.filter(|device| !device.is_empty()), ten_bit).await
}

/// `probe`, on a given VAAPI render node (`None` = the settled one).
async fn probe_with(encoder: &str, vaapi_device_override: Option<&str>, ten_bit: bool) -> Result<(), String> {
    probe_sample(encoder, vaapi_device_override, "color=size=256x144:rate=1", &[], ten_bit).await
}

pub(crate) async fn probe_hevc_mode(
    (width, height): (u32, u32), fps: u32, options: &[String],
) -> Result<(), String> {
    let sample = format!("color=size={width}x{height}:rate={fps}");
    probe_sample("hevc_vaapi", None, &sample, options, false).await
}

async fn probe_sample(
    encoder: &str, vaapi_device_override: Option<&str>, sample: &str, options: &[String], ten_bit: bool,
) -> Result<(), String> {
    let device = vaapi_device_override.map(str::to_string).unwrap_or_else(|| vaapi_device(encoder));
    let mut args: Vec<String> = [
        "-hide_banner",
        "-loglevel",
        "error",
        "-nostdin",
        // A successful process exit does not otherwise prove that a frame was encoded.
        "-abort_on",
        "empty_output",
        "-f",
        "lavfi",
        "-i",
        sample,
        "-frames:v",
        "1",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    if !ten_bit {
        args.extend(["-pix_fmt", "nv12"].map(String::from));
    }
    args.extend(setup_args(encoder, &device, ten_bit));
    args.extend(["-c:v", encoder].map(String::from));
    if ten_bit {
        args.extend(["-profile:v", "main10"].map(String::from));
    }
    args.extend_from_slice(options);
    args.extend(["-f", "null", "-"].map(String::from));
    let run = tokio::process::Command::new("ffmpeg")
        .args(&args)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .output();
    match tokio::time::timeout(std::time::Duration::from_secs(8), run).await {
        Ok(Ok(out)) if out.status.success() => Ok(()),
        Ok(Ok(out)) => {
            // The first line is the cause ("Cannot load libcuda.so.1");
            // the last is ffmpeg's generic "Nothing was written" epilogue.
            let err = String::from_utf8_lossy(&out.stderr);
            let first = err
                .lines()
                .map(str::trim)
                .find(|l| !l.is_empty())
                .unwrap_or("ffmpeg failed without a message");
            // Drop the "[h264_amf @ 0x55bd…] " context prefixes.
            let mut msg = first;
            while let Some(rest) = msg.strip_prefix('[').and_then(|r| r.split_once("] ")) {
                msg = rest.1;
            }
            Err(msg.to_string())
        }
        Ok(Err(e)) => Err(format!("could not run ffmpeg: {}", e)),
        Err(_) => Err("no frame within 8 s".to_string()),
    }
}

/// Whether this ffmpeg's `encoder` accepts `-option`. A successful help
/// response naming that encoder without the option is conclusive; operational
/// failures are returned so callers do not cache them as absence.
pub async fn has_option(encoder: &str, option: &str) -> anyhow::Result<bool> {
    let out = tokio::process::Command::new("ffmpeg")
        .args(["-hide_banner", "-h", &format!("encoder={}", encoder)])
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .output()
        .await
        .map_err(|error| anyhow::anyhow!("could not ask ffmpeg about {}: {}", encoder, error))?;
    if out.status.success() {
        let help = String::from_utf8_lossy(&out.stdout);
        parse_option_help(&help, encoder, option)
    } else {
        anyhow::bail!("ffmpeg help for {} exited with {}", encoder, out.status)
    }
}

fn parse_option_help(help: &str, encoder: &str, option: &str) -> anyhow::Result<bool> {
    anyhow::ensure!(
        help_describes_encoder(help, encoder),
        "ffmpeg help did not identify encoder {}",
        encoder,
    );
    Ok(help_lists_option(help, option))
}

fn help_describes_encoder(help: &str, encoder: &str) -> bool {
    help.lines()
        .next()
        .and_then(|line| line.trim().strip_prefix("Encoder "))
        .and_then(|description| description.split_whitespace().next())
        == Some(encoder)
}

fn help_lists_option(help: &str, option: &str) -> bool {
    let flag = format!("-{}", option);
    help.lines().any(|line| line.split_whitespace().next() == Some(flag.as_str()))
}

pub async fn works(encoder: &str) -> bool {
    probe(encoder).await.is_ok()
}

/// `configured` if it works, otherwise the first candidate that does — with
/// a log line saying why the configuration was overridden. `None` only when
/// nothing encodes at all, in which case the caller should say so and stop.
pub async fn resolve(configured: &str) -> Option<String> {
    // The old gstreamer-style alias.
    let configured = if configured == "vaapih264enc" { "h264_vaapi" } else { configured };
    let first = match probe(configured).await {
        Ok(()) => return Some(configured.to_string()),
        Err(e) => e,
    };
    // Once more before overriding what the user chose: at login a hybrid
    // laptop's discrete GPU may still be waking up, or its driver still
    // loading, and replacing the encoder is saved to the config.
    info!("Encoder {} failed a test frame ({}), trying once more", configured, first);
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let reason = match probe(configured).await {
        Ok(()) => return Some(configured.to_string()),
        Err(e) => e,
    };
    let mut fallback = None;
    for e in CANDIDATES.into_iter().filter(|e| *e != configured) {
        if works(e).await {
            fallback = Some(e);
            break;
        }
    }
    match fallback {
        Some(e) => {
            warn!(
                "Encoder {} does not work on this machine ({}) — using {} instead. \
                 (Set `encoder` in the config or the GUI to keep a different choice.)",
                configured, reason, e
            );
            Some(e.to_string())
        }
        None => {
            info!("No H.264 encoder works here: tried {}", CANDIDATES.join(", "));
            None
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn spots_an_nvidia_render_node() {
        let intel_and_nvidia = vec![(128, "i915".to_string()), (129, "nvidia".to_string())];
        assert!(has_nvidia(&intel_and_nvidia));
        assert!(!has_nvidia(&[(128, "amdgpu".to_string())]));
        assert!(!has_nvidia(&[]));
    }

    use super::*;

    #[test]
    fn skips_nvidia_and_keeps_node_order() {
        let found = vec![
            (129, "i915".to_string()),
            (128, "nvidia".to_string()),
            (130, "amdgpu".to_string()),
        ];
        assert_eq!(order_nodes(found), ["/dev/dri/renderD129", "/dev/dri/renderD130"]);
        assert!(order_nodes(vec![(128, "nvidia".into())]).is_empty());
    }

    #[test]
    fn finds_an_option_only_where_ffmpeg_lists_it() {
        let help = "h264_vaapi AVOptions:\n  -async_depth  <int>  E..V... Maximum processing parallelism\n  -low_power  <boolean>  uses async_depth internally\n";
        assert!(help_lists_option(help, "async_depth"));
        assert!(help_lists_option(help, "low_power"));
        assert!(!help_lists_option(help, "async"));
        assert!(!help_lists_option("h264_vaapi AVOptions:\n", "async_depth"));
    }

    #[test]
    fn help_query_must_identify_the_requested_encoder() {
        assert!(!parse_option_help(
            "Encoder h264_vaapi [H.264/AVC (VAAPI)]:\nAVOptions:\n  -other_option <int>",
            "h264_vaapi",
            "async_depth",
        ).unwrap(), "named encoder without option is conclusive absence");
        assert!(parse_option_help(
            "Codec 'h264_vaapi' is not recognized by FFmpeg.\n",
            "h264_vaapi",
            "async_depth",
        ).is_err(), "unknown encoder output must remain retryable");
        assert!(parse_option_help(
            "Encoder hevc_vaapi [HEVC (VAAPI)]:\n  -async_depth <int>",
            "h264_vaapi",
            "async_depth",
        ).is_err(), "a mismatched heading is not a conclusive query");
    }

    #[tokio::test]
    #[ignore = "requires FFmpeg with libx264"]
    async fn encoder_probe_requires_an_encoded_frame() {
        probe_sample("libx264", None, "color=size=256x144:rate=1:duration=1", &[], false)
            .await
            .expect("one frame must pass the encoder probe");
        assert!(
            probe_sample("libx264", None, "color=size=256x144:rate=1:duration=0", &[], false)
                .await
                .is_err(),
            "an empty output must fail the encoder probe"
        );
    }

    #[test]
    fn vaapi_setup_names_the_chosen_render_node() {
        let a = setup_args("h264_vaapi", "/dev/dri/renderD129", false);
        assert_eq!(a[0], "-vaapi_device");
        assert_eq!(a[1], "/dev/dri/renderD129");
        assert_eq!(setup_args("hevc_vaapi", "/dev/dri/renderD129", true)[3], "format=p010le,hwupload");
        assert_eq!(setup_args("hevc_nvenc", "", true), ["-vf", "format=p010le"]);
        assert!(setup_args("h264_nvenc", "/dev/dri/renderD129", false).is_empty());
    }

    #[test]
    fn vaapi_render_node_is_selected_independently_for_each_codec() {
        let (_, avc) = vaapi_render_node("h264_vaapi");
        let (alias, old_avc) = vaapi_render_node("vaapih264enc");
        let (name, hevc) = vaapi_render_node("hevc_vaapi");
        assert_eq!(alias, "h264_vaapi");
        assert_eq!(name, "hevc_vaapi");
        assert!(std::ptr::eq(avc, old_avc));
        assert!(!std::ptr::eq(avc, hevc));
    }
}
