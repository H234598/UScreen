mod avi;
#[path = "../../shared/adb_endpoint.rs"]
mod adb_endpoint;
mod adb_mdns;
mod adb_server;
mod admission;
mod bluetooth;
mod capture;
mod config;
#[path = "../../shared/config_store.rs"]
mod config_store;
mod cosmic;
mod daemon_handover;
mod desktop_mirror;
mod display_standby;
// Production may provision a device. The route actor is not yet admitted.
#[allow(dead_code)]
mod display_role;
#[path = "../../shared/daemon_process.rs"]
mod daemon_process;
mod doctor;
mod edid;
#[cfg(feature = "inproc-encoder")]
mod encoder;
mod encoders;
mod frame_revision;
mod gnome;
mod helper_process;
mod hyprland;
mod kwin;
mod input;
mod latency;
mod live_rates;
mod mirror_video;
mod osk;
mod preview;
mod reexec;
// The ADB role transaction will own this pair when it is enabled.
#[allow(dead_code)]
mod role_relay;
mod runtime;
mod stream;
mod tablet_media;
mod tray;
mod update;
mod usb_slot_presence;
mod vdisplay;
mod x11;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tablet_media::SpeakerRoute;
use tokio::signal;
use tokio::sync::{broadcast, watch};
use tracing::{error, info, warn};

#[derive(Parser)]
#[command(
    name = "uscreen",
    version,
    about = "USB second-screen server for Linux"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,

    #[arg(long = "display")]
    display: Option<String>,

    /// Explicit EDID override. By default an EDID is generated at runtime
    /// for the configured (or tablet-reported) resolution.
    #[arg(long = "edid")]
    edid: Option<PathBuf>,

    #[arg(long = "helper", default_value = "host/evdi/evdi_helper")]
    helper: PathBuf,

    #[arg(long = "auto-vdisplay", default_value_t = true)]
    auto_vdisplay: bool,

    /// Defaults come from ~/.config/uscreen/config.toml; CLI flags override.
    #[arg(long = "encoder")]
    encoder: Option<String>,

    #[arg(long = "fps")]
    fps: Option<u32>,

    #[arg(long = "bitrate")]
    bitrate: Option<u32>,

    #[arg(long = "width")]
    width: Option<u32>,

    #[arg(long = "height")]
    height: Option<u32>,

    #[arg(long = "quality")]
    quality: Option<u32>,

    /// Integer downscale for the stream only; the desktop keeps its native mode.
    #[arg(long = "stream-scale")]
    stream_scale: Option<u32>,

    /// Drive the laptop's own screen with the pen instead of streaming a second
    /// display to the tablet.
    #[arg(long = "pen-only")]
    pen_only: bool,

    #[arg(long = "video-port")]
    video_port: Option<u16>,

    #[arg(long = "input-port")]
    input_port: Option<u16>,

    #[arg(long, global = true, hide = true)]
    reexec_fd: Option<i32>,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the uscreen daemon
    Start {
        #[arg(long = "daemon", short = 'd')]
        daemonize: bool,
    },
    /// Stop the uscreen daemon
    Stop,
    /// Reload the executable without removing the displays
    Reload,
    /// Show daemon status
    Status {
        /// Check the current X11 layout against the saved Cinnamon profile
        #[arg(long)]
        check_x11_layout: bool,
    },
    /// List available displays
    ListDisplays,
    /// Set the tablet up to connect over Wi-Fi, so the cable becomes optional
    Wifi {
        /// Forget the remembered address and stop reconnecting
        #[arg(long = "off")]
        off: bool,
    },
    /// Connect an ADB tablet over an established Bluetooth PAN
    Bluetooth {
        /// The tablet's PAN address and current ADB connection port
        endpoint: std::net::SocketAddr,
    },
    /// Provision display-role authority on one explicitly enabled USB tablet
    EnrollDisplayRole {
        hardware: String,
        #[arg(long, default_value_t = 0)]
        android_user: u32,
    },
    /// Diagnose the whole setup and report what is wrong
    Doctor,
    /// Check that an encoder can encode a test frame, without starting the daemon
    CheckEncoder {
        encoder: String,
        /// Render node to check; an explicit empty value selects a device automatically
        #[arg(long)]
        vaapi_device: Option<String>,
        /// Encode the test frame as HEVC Main10
        #[arg(long)]
        ten_bit: bool,
    },
    /// Apply committed video defaults to the running daemon without a restart
    ApplyRates {
        #[arg(long = "fps")]
        frame_rate: Option<u32>,
        #[arg(long = "bitrate")]
        video_bitrate: Option<u32>,
        #[arg(long = "quality")]
        video_quality: Option<u32>,
    },
    #[command(hide = true)]
    X11Quiesce {
        helpers: String,
        restart: Option<String>,
    },
    #[command(hide = true)]
    X11DisableCapture { helper: String },
    #[command(hide = true)]
    X11RestartPre { job: Option<String> },
    #[command(hide = true)]
    X11RestartRestore { helpers: String, claim: String },
    #[command(hide = true)]
    X11RestartHint { helpers: String, claim: String, target: String },
}

type IncomingHandover = reexec::Inherited<serde_json::Value>;

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    if args.next().is_some_and(|arg| arg == reexec::VERSION_ARGUMENT) && args.next().is_none() {
        print!("{}", reexec::protocol_banner());
        return Ok(());
    }
    let cli = Cli::parse();
    let mut incoming = cli.reexec_fd.map(|fd| {
        // Claim inherited descriptors before the Tokio runtime starts its
        // workers. Only the sealed, same-process handover can supply them.
        unsafe { reexec::receive::<serde_json::Value>(fd) }
    }).transpose().context("Receive host handover")?;
    setup_logging();
    let result = tokio::runtime::Builder::new_multi_thread().enable_all().build()
        .context("Start the host async runtime")
        .and_then(|runtime| runtime.block_on(run_cli(cli, &mut incoming)));
    if let (Err(error), Some(mut incoming)) = (&result, incoming) {
        if incoming.can_rollback() {
            warn!("Candidate startup rejected the handover: {error:#}. Resuming the previous image.");
            return incoming.rollback(&daemon_handover::arguments())
                .map(|never| match never {}).context("Roll back host handover");
        }
    }
    result
}

async fn run_cli(cli: Cli, incoming: &mut Option<IncomingHandover>) -> Result<()> {
    anyhow::ensure!(incoming.is_none() || matches!(&cli.command, Some(Commands::Start { .. }) | None),
        "Only the host daemon can receive a handover");
    match &cli.command {
        Some(Commands::Start { .. }) | None => {
            info!("Starting uscreen daemon");
            run_daemon(cli, incoming).await?;
        }
        Some(Commands::Stop) => stop_daemon().await?,
        Some(Commands::Reload) => live_rates::reload().await?,
        Some(Commands::Status { check_x11_layout: true }) => x11::check_saved_restart_layout()?,
        Some(Commands::Status { check_x11_layout: false }) => show_status().await?,
        Some(Commands::ListDisplays) => list_displays().await?,
        Some(Commands::Wifi { off }) => setup_wifi(*off).await?,
        Some(Commands::Bluetooth { endpoint }) => bluetooth::connect(*endpoint).await?,
        Some(Commands::EnrollDisplayRole { hardware, android_user }) => {
            let package = std::env::var("USCREEN_ANDROID_PACKAGE").unwrap_or_else(|_| "com.uscreen".into());
            display_role::enroll(hardware, &package, *android_user).await?;
            info!("Display-role authority provisioned for {hardware}");
        }
        Some(Commands::Doctor) => doctor::run().await?,
        Some(Commands::X11Quiesce { helpers, restart }) => x11::quiesce_in_child(helpers, restart.as_deref())?,
        Some(Commands::X11DisableCapture { helper }) => x11::role_output::disable_capture_in_child(helper)?,
        Some(Commands::X11RestartPre { job }) => x11::restart_pre(job.as_deref()).await?,
        Some(Commands::X11RestartRestore { helpers, claim }) => x11::restore_restart_in_child(helpers, serde_json::from_str(claim)?)?,
        Some(Commands::X11RestartHint { helpers, claim, target }) =>
            x11::restore_restart_hint_in_child(helpers, claim, target)?,
        Some(Commands::ApplyRates { frame_rate, video_bitrate, video_quality }) => {
            live_rates::request(live_rates::RateEdits {
                fps: *frame_rate, bitrate: *video_bitrate, quality: *video_quality,
            }).await?;
        }
        Some(Commands::CheckEncoder { encoder, vaapi_device, ten_bit }) => {
            let encoder = if encoder == "vaapih264enc" { "h264_vaapi" } else { encoder };
            let result = if *ten_bit {
                encoders::probe_ten_bit(encoder, vaapi_device.as_deref()).await
            } else {
                encoders::probe_on_device(encoder, vaapi_device.as_deref()).await
            };
            result.map_err(anyhow::Error::msg)?;
        }
    }

    Ok(())
}

fn setup_logging() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "uscreen=info".into()),
        )
        .with_target(true)
        .with_line_number(true)
        .init();
}

async fn run_daemon(cli: Cli, incoming: &mut Option<IncomingHandover>) -> Result<()> {
    let normal_start = incoming.is_none();
    // Handle a stop that lands while startup is still probing the devices.
    let mut sigterm = signal::unix::signal(signal::unix::SignalKind::terminate())?;
    let pid_path = get_pid_path();
    if let Some(parent) = pid_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }

    if let Some(pid) = read_daemon_pid(&pid_path).filter(|pid| is_daemon(*pid)) {
        anyhow::bail!("uscreen daemon already running (PID: {pid}). Run `uscreen stop` first.");
    }

    // A daemon that lost its PID file (see remove_pid_file_if_ours) is still
    // a daemon; two of them fight over the EVDI device and the FIFO.
    let others = other_daemons();
    if !others.is_empty() {
        anyhow::bail!(
            "uscreen daemon already running (PID {:?}, untracked). Run `uscreen stop` first.",
            others
        );
    }

    // Write PID file for clean stop/status
    let pid = std::process::id();
    std::fs::write(&pid_path, pid.to_string())?;

    // Settings precedence: CLI flag > config file > built-in default
    // `load()` clamps unusable values, but leaving the bad number on disk means
    // the GUI keeps showing it and writes it straight back. Heal the file once,
    // here, so every tool agrees on what the settings actually are.
    if incoming.is_none() {
        match config::FileConfig::update(|_| {}) {
            Ok(true) => info!("Rewrote out-of-range settings in {:?}", config::config_path()),
            Ok(false) => {}
            Err(e) => warn!("Could not rewrite the config file: {e:#}"),
        }
    }
    let file_cfg = config::FileConfig::load();
    // Trust the configured encoder only once it has encoded a frame. A fresh
    // config says h264_nvenc, and on a machine without NVIDIA that used to
    // mean ffmpeg dying on every start while the tablet showed a spinner
    // forever (#15). A CLI flag is an explicit request and is left alone.
    let encoder = match cli.encoder.clone() {
        Some(e) => e,
        None => match encoders::resolve(&file_cfg.encoder).await {
            Some(e) => {
                if e != file_cfg.encoder && incoming.is_none() {
                    match config::FileConfig::update(|config| {
                        if config.encoder == file_cfg.encoder && config.vaapi_device == file_cfg.vaapi_device {
                            config.encoder = e.clone();
                        }
                    }) {
                        Ok(true) => info!("Saved encoder = {} to the config", e),
                        Ok(false) => {}
                        Err(err) => warn!("Could not save the encoder choice: {err:#}"),
                    }
                }
                e
            }
            None => anyhow::bail!(
                "No working H.264 encoder: ffmpeg could not encode a frame with any of {}. \
                 On Fedora, ffmpeg from RPM Fusion is needed; elsewhere check that ffmpeg \
                 is the full build.",
                encoders::CANDIDATES.join(", ")
            ),
        },
    };
    // The external encoder's option list does not depend on its render node.
    capture::warm_initial_external_encoder(&encoder, file_cfg.ten_bit);
    // Settle the VAAPI render node now, also for an encoder given on the
    // command line, which skips the probe that would otherwise do it.
    if encoder.contains("vaapi") {
        encoders::ensure_vaapi_device(&file_cfg.vaapi_device, &encoder).await;
    }
    let use_tablet_encoders = cli.encoder.is_none();
    let check_tablet_software_avc = use_tablet_encoders
        && capture::Codec::from_encoder(&encoder) == capture::Codec::H264
        && file_cfg.tablets.values().any(|profile| profile.low_bitrate_software_avc == Some(true));
    let check_tablet_hevc = use_tablet_encoders
        && file_cfg.tablets.values().any(|profile| profile.hevc_vaapi == Some(true));
    // Software AVC has no VAAPI device to select, so it can be checked while
    // the HEVC probe runs on its selected render node.
    let (tablet_software_avc, tablet_hevc_vaapi) = tokio::join!(
        async {
            check_tablet_software_avc
                && (encoder == "libx264" || encoders::works("libx264").await)
        },
        async {
            check_tablet_hevc
                && (encoder == "hevc_vaapi"
                    || encoders::probe_on_device("hevc_vaapi", Some(&file_cfg.vaapi_device)).await.is_ok())
        },
    );
    if check_tablet_software_avc && !tablet_software_avc {
        warn!("Tablet software AVC is enabled but libx264 could not encode a test frame; using {encoder}");
    }
    if check_tablet_hevc && !tablet_hevc_vaapi {
        warn!("Tablet HEVC is enabled but hevc_vaapi could not encode a test frame; using {encoder}");
    }
    let fps_choice = config::sanitize_fps(cli.fps.unwrap_or(file_cfg.fps));
    let fps_global_auto = file_cfg.fps == config::AUTO_FPS && cli.fps.is_none();
    let fps = if fps_choice == config::AUTO_FPS { config::DEFAULT_FPS } else { fps_choice };
    let bitrate = cli.bitrate.unwrap_or(file_cfg.bitrate);
    let width = cli.width.unwrap_or(file_cfg.width);
    let height = cli.height.unwrap_or(file_cfg.height);
    let app_package = std::env::var("USCREEN_ANDROID_PACKAGE").unwrap_or_else(|_| "com.uscreen".into());
    if !valid_android_package(&app_package) {
        anyhow::bail!("USCREEN_ANDROID_PACKAGE must be a valid Android application ID");
    }
    let quality = cli.quality.unwrap_or(file_cfg.quality);
    let stream_scale = cli.stream_scale.unwrap_or(file_cfg.stream_scale);
    let evdi_cards = vdisplay::evdi_cards();
    let server_options = daemon_handover::ServerOptions {
        video_port: cli.video_port, input_port: cli.input_port, pen_only: cli.pen_only,
    };
    let server_settings = server_options.resolve(&file_cfg, evdi_cards.len());
    let daemon_handover::ServerSettings { video_port, input_port, slots: slot_count, pen_only, .. } = server_settings;

    let mut cap_config = capture::CaptureConfig {
        helper_path: find_helper(&cli.helper),
        edid_path: cli.edid.clone(),
        encoder: encoder.clone(),
        fps,
        panel_fps: None,
        bitrate,
        width,
        height,
        quality,
        // Replaced as soon as the tablet reports its real panel size.
        width_mm: edid::DEFAULT_WIDTH_MM,
        height_mm: edid::DEFAULT_HEIGHT_MM,
        stream_scale,
        position: config::Position::parse_or_default(&file_cfg.position),
        ten_bit: file_cfg.ten_bit,
        instance: 0,
        // With several tablets every helper is pinned to its own card; the
        // helper's own search would give each of them the same one.
        card: if slot_count > 1 { evdi_cards.first().copied() } else { None },
    };

    let mut mirror_sources: HashMap<_, _> = file_cfg.tablets.iter()
        .filter_map(|(tablet, profile)| Some((tablet.clone(), profile.mirror_source.clone()?)))
        .collect();
    let mut mirror_hardware: Vec<_> = if file_cfg.require_token {
        mirror_sources.keys().cloned().collect()
    } else {
        Vec::new()
    };
    mirror_hardware.sort_unstable();
    let prepared = if let Some(inherited) = incoming.as_ref() {
        let snapshot: daemon_handover::Snapshot = serde_json::from_value(inherited.payload().clone())
            .map_err(|_| anyhow::anyhow!("Cannot decode host state from the handover"))?;
        let is_rollback = inherited.is_rollback();
        let (ordered, new_mirrors) = snapshot.mirror_order(mirror_hardware, is_rollback)?;
        mirror_hardware = ordered;
        if is_rollback {
            mirror_sources.retain(|hardware, _| mirror_hardware.contains(hardware));
        }
        let input_owners = handover_input_owners(slot_count, &mirror_hardware);
        Some(snapshot.prepare(daemon_handover::Startup {
            server: server_settings,
            app_package: &app_package,
            cards: &evdi_cards,
            helper: &cap_config.helper_path,
            input_owners: &input_owners,
            new_mirrors,
        }, inherited.fds()).await?)
    } else {
        None
    };

    // Reconnected tablets continue to authenticate with the original session.
    let token = if let Some(prepared) = &prepared {
        prepared.token.clone()
    } else if file_cfg.require_token {
        // Fail closed. Running without a token because the runtime dir was
        // unwritable would quietly turn a required check into no check.
        match runtime::new_session_token() {
            Ok(t) => Some(t),
            Err(e) => anyhow::bail!(
                "require_token is on but no session token could be created: {}. \
                 Fix the runtime directory, or set require_token = false.",
                e
            ),
        }
    } else {
        warn!("require_token = false: any local process can read the screen and inject input");
        None
    };
    let media_token = if let Some(prepared) = &prepared {
        prepared.media_token.clone()
    } else {
        token.as_ref().and_then(|_| match runtime::new_media_token() {
            Ok(secret) => Some(secret),
            Err(error) => {
                warn!("Tablet media authentication is unavailable: {error}");
                None
            }
        })
    };
    let (relaunch, relaunch_rx) = watch::channel(());

    let mirrors = stream::MirrorViewers::new(mirror_hardware.into_iter(), slot_count.max(1))?;
    let mut mirror_listeners = HashMap::new();
    for (hardware, _) in mirrors.iter() {
        let listener = bind_mirror_listener(video_port, input_port, slot_count).await?;
        let port = listener.local_addr()?.port();
        let speaker_token = runtime::random_hex().context("create mirror speaker token")?;
        let input_token = runtime::random_hex().context("create mirror input token")?;
        mirror_listeners.insert(hardware.clone(), (listener, port, speaker_token, input_token));
    }

    let mut direct_listeners = HashMap::new();
    if let Some(prepared) = &prepared {
        for instance in std::iter::once(0).chain(prepared.displays.keys().copied().filter(|&slot| slot != 0)) {
            let offset = 2 * instance as u16;
            let listeners = DirectListeners::bind(video_port + offset, input_port + offset).await?;
            direct_listeners.insert(instance, listeners);
        }
    }
    // From here the daemon owns the kernel devices. Rollback is only safe
    // before device wrappers and running capture loops have been installed.
    let rolled_back = incoming.take().is_some_and(|handover| handover.is_rollback());
    let (mut resumed_displays, mut retained_inputs, mut reload_reply) = prepared.map_or_else(
        || (HashMap::new(), HashMap::new(), None),
        |prepared| (prepared.displays, prepared.inputs.into_slots().into_iter().collect(), prepared.reply),
    );
    let mut active_slots: Vec<_> = resumed_displays.keys().copied().collect();
    active_slots.sort_unstable();
    // Pen-only mode still needs the primary input server without an EVDI card.
    let input_slots: Vec<_> = (0..slot_count.max(1)).map(|slot| {
        retained_inputs.remove(&input::handover::Owner::Display { slot })
            .unwrap_or_else(|| input::InputDeviceSlot::new(slot))
    }).collect();
    let camera_sync_routes: Vec<_> = input_slots.iter().map(|_| watch::Sender::new(None)).collect();
    let (primary_speaker_route, primary_speaker_rx) = watch::channel(SpeakerRoute::Unspecified);
    let (primary_display, primary_capture) = resumed_displays.remove(&0)
        .map_or((None, None), |active| (Some(active.display), Some(active.capture)));

    let input_config = input::InputConfig {
        port: input_port,
        instance: 0,
        token: token.clone(),
        media_token: media_token.clone(),
        speaker_route: Some(primary_speaker_rx),
        camera_sync_route: Some(camera_sync_routes[0].subscribe()),
        codec: capture::Codec::from_encoder(&encoder).name().to_string(),
        virtual_width: width,
        virtual_height: height,
        pointer_handoff: file_cfg.pointer_handoff,
    };

    // Which of the two jobs the tablet is doing. Switchable at runtime from
    // the tablet's own settings, so it lives in a channel the input server,
    // the capture manager and the config writer all follow.
    let (mode_tx, _) = watch::channel(pen_only);

    // Live-tunable settings (from the tablet app or by editing the config
    // file). A change restarts the encoder on the fly.
    let initial_settings = capture::EncoderSettings {
        encoder: encoder.clone(),
        tablet_software_avc: false,
        tablet_hevc_vaapi: false,
        fps,
        fps_choice,
        fps_global_auto,
        panel_fps: None,
        bitrate,
        width,
        height,
        quality,
        width_mm: edid::DEFAULT_WIDTH_MM,
        height_mm: edid::DEFAULT_HEIGHT_MM,
        stream_scale,
        requested_fps: Default::default(),
        requested_bitrate: Default::default(),
    };
    let primary_settings = primary_display.as_ref().map_or(initial_settings, |display| display.settings.clone());
    if primary_capture.is_some() {
        capture::CaptureManager::seed_capture_settings(&mut cap_config, &primary_settings);
    }
    let (settings_tx, settings_rx) = watch::channel(primary_settings);

    let (assigned_tablets, layout_assignments) = watch::channel(active_slots);
    let mut capture_mgr = capture::CaptureManager::new(cap_config, layout_assignments.clone());
    if let Some(capture) = primary_capture {
        capture_mgr.adopt_prepared(capture)?;
    }
    let layout_handle = x11::active().then(|| {
        tokio::spawn(x11::restore_after_tablet_removals(layout_assignments))
    });
    let card_rx = capture_mgr.card_rx();
    let preview_size_rx = capture_mgr.stream_size_rx();
    let preview_producer_rx = capture_mgr.preview_producer_rx();
    let latency = capture_mgr.latency_tracker();
    let stream_srv = stream::StreamServer::new(
        stream::StreamConfig {
            video_port, token: token.clone(), mirrors: mirrors.clone(), settings: Some(settings_rx.clone()),
        },
        capture_mgr.video_sessions(),
        capture_mgr.idr_request_flag(),
    );
    let admission = admission::Admission::default();
    let input_srv = input::InputServer::new(
        input_config,
        Some(settings_tx.clone()),
        mode_tx.clone(),
        latency,
        relaunch,
        card_rx.clone(),
        input_slots[0].clone(),
        admission.clone(),
    );

    // Deliberately shallow. This ring is pure latency when it fills: 256 frames
    // is four seconds of backlog at 60 fps, and a client that fell behind would
    // dutifully receive all of it instead of skipping to something current.
    // At 8, `RecvError::Lagged` fires early and the skip-to-newest-IDR path in
    // the stream server actually gets a chance to run.
    let (video_tx, _) = broadcast::channel(stream::VIDEO_QUEUE_CAPACITY);

    // The tablet is a touchscreen as far as the desktop is concerned, so the
    // virtual keyboard would pop up over the screen being used as a monitor.
    osk::disable().await;

    info!("=== uscreen daemon starting ===");
    info!("  Resolution: {}x{} @ {}fps", width, height, fps);
    info!("  Encoder: {}", encoder);
    info!("  Bitrate: {} kbps", bitrate);
    info!("  Stream port: {}", video_port);
    info!("  Input port: {}", input_port);

    // Tablet presence, published by the ADB monitor.
    let (tablet_tx, tablet_rx) = watch::channel(primary_display.is_some());
    let tray_tablet_rx = tablet_tx.subscribe();

    // What the capture manager actually follows: the virtual display should
    // exist exactly while a tablet is attached *and* being used as a screen.
    // Folding the mode in here is what makes switching live — the capture
    // manager already knows how to raise and tear down the display on this
    // signal, and cannot tell the difference between an unplugged tablet and
    // one that is currently a drawing surface.
    let (gate_rx, _) = display_gate(tablet_rx, mode_tx.subscribe());

    // Cooperative shutdown: the capture task must get a chance to kill and reap
    // ffmpeg/evdi_helper before the process exits, or they linger holding the
    // capture FIFO and collide with the next start.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    if pen_only {
        info!("Starting in pen-only mode: the tablet drives this machine's own");
        info!("  screen with the pen. No virtual display, no encoding.");
    }

    let video_tx_cap = video_tx.clone();
    let capture_admission = admission.clone();
    let settings_rx_cap = settings_rx.clone();
    let cap_handle = tokio::spawn(async move {
        // Started in both modes. In pen-only the gate below holds the virtual
        // output disabled and nothing is encoded, but the helper is up and
        // ready — which is what lets a switch back to second-screen mode show
        // a picture immediately instead of rebuilding the pipeline first.
        if let Err(e) = capture_mgr
            .stream_frames(video_tx_cap, settings_rx_cap, gate_rx, shutdown_rx, capture_admission)
            .await
        {
            error!("Capture manager failed: {}", e);
        }
    });

    let video_rx = video_tx.subscribe();
    let (video_listener, input_listener) = direct_listeners.remove(&0).map_or(
        (None, None), |listeners| (Some(listeners.video), Some(listeners.input)),
    );
    let stream_stop = shutdown_tx.subscribe();
    let stream_handle = tokio::spawn(async move {
        if let Err(e) = stream_srv.run(video_rx, stream_stop, video_listener).await {
            error!("Stream server failed: {}", e);
        }
    });

    let input_stop = shutdown_tx.subscribe();
    let input_handle = tokio::spawn(async move {
        if let Err(e) = input_srv.run(input_stop, input_listener).await {
            error!("Input server failed: {}", e);
        }
    });

    let high_quality_preview = mirror_sources.keys().any(|hardware| {
        file_cfg.tablets.get(hardware).is_some_and(|profile| profile.mirror_preview == Some(true))
    });
    let preview = preview::PreviewServer::start(
        0, &mirrors, preview_size_rx, preview_producer_rx, shutdown_tx.subscribe(), admission.clone(), high_quality_preview,
    );
    let preview_video_port = preview.as_ref().map(|(port, _)| *port);

    // Fields the user overrode on the command line for this run only. They
    // must not be written back: a flag is not a settings change, and
    // persisting one silently rewrites the user's configuration behind them.
    let cli_overrides = (
        cli.encoder.is_some(),
        cli.fps.is_some(),
        cli.bitrate.is_some(),
        cli.width.is_some(),
        cli.height.is_some(),
    );

    // Which tablet the settings being saved belong to, so they can be
    // remembered per device as well as globally.
    let (serial_tx, serial_rx) = watch::channel(primary_display.as_ref().map(|display| display.hardware.clone()));

    // Persist settings changes pushed at runtime back to the config file
    let serial_rx_save = serial_rx.clone();
    let mut settings_rx_save = settings_rx.clone();
    let mut previous = settings_rx_save.borrow_and_update().clone();
    let save_handle = tokio::spawn(async move {
        while settings_rx_save.changed().await.is_ok() {
            let s = settings_rx_save.borrow_and_update().clone();
            let serial = serial_rx_save.borrow().clone();
            let next = s.clone();
            let before = previous.clone();
            let result = config::FileConfig::update_async(move |cfg| {
                let (s, previous) = (next, before);
                if !cli_overrides.0 && s.encoder != previous.encoder { cfg.encoder = s.encoder.clone(); }
                if let Some(bitrate) = s.requested_bitrate.value.filter(|_| !cli_overrides.2 && s.requested_bitrate != previous.requested_bitrate) {
                    cfg.bitrate = bitrate;
                }
                if !cli_overrides.3 && s.width != previous.width { cfg.width = s.width; }
                if !cli_overrides.4 && s.height != previous.height { cfg.height = s.height; }
                // Keep this tablet's own dimensions for its next session.
                if let Some(serial) = serial {
                    let p = cfg.tablets.entry(serial).or_default();
                    save_tablet_rates(p, &s, &previous, cli_overrides.1, cli_overrides.2);
                    if s.width > 0 && s.height > 0 && (p.width == 0 || p.height == 0
                        || (s.width, s.height) != (previous.width, previous.height))
                    {
                        p.width = s.width;
                        p.height = s.height;
                    }
                    if s.width_mm > 0 && s.height_mm > 0 && (p.width_mm == 0 || p.height_mm == 0
                        || (s.width_mm, s.height_mm) != (previous.width_mm, previous.height_mm))
                    {
                        p.width_mm = s.width_mm;
                        p.height_mm = s.height_mm;
                    }
                }
            }).await;
            match result {
                Ok(written) => {
                    previous = s;
                    if written {
                        info!("Settings saved to {:?}", config::config_path());
                    }
                }
                Err(e) => warn!("Failed to persist settings: {e:#}"),
            }
        }
    });

    // Remember which mode the tablet was left in. Unlike the --pen-only flag,
    // which is a one-off for this run and never written back, a switch made
    // from the tablet is a deliberate choice and should survive a restart.
    let mut mode_rx_save = mode_tx.subscribe();
    let mode_save_handle = tokio::spawn(async move {
        while mode_rx_save.changed().await.is_ok() {
            let pen_only = *mode_rx_save.borrow();
            if let Err(e) = config::FileConfig::update_async(move |cfg| cfg.pen_only = pen_only).await {
                warn!("Failed to persist mode: {e:#}");
            }
        }
    });

    // The daemon's only face on the desktop. It follows the same channels the
    // rest of the daemon does, so it cannot drift out of step with what is
    // actually running.
    // Once a day, ask GitHub whether there is a newer release. Reported in
    // the tray and by doctor; never installed from here.
    let (update_tx, update_rx) = watch::channel::<update::Available>(None);
    let update_handle = if file_cfg.check_updates {
        Some(tokio::spawn(async move { update::run(update_tx).await }))
    } else {
        None
    };

    let tray_mode_tx = mode_tx.clone();
    let (tray_quit_tx, mut tray_quit_rx) = watch::channel(false);
    let tray_handle = tokio::spawn(async move {
        tray::run(tray_mode_tx, tray_tablet_rx, tray_quit_tx, update_rx).await;
    });

    // Plug-and-play: watch for the tablet over ADB, set up port forwarding
    // and launch the app whenever it's (re)connected.
    let auto_launch = file_cfg.auto_launch_app;
    let adb_token = token.clone();
    let mut mirror_controls = std::collections::HashMap::new();
    let mirror_wake = Arc::new(tokio::sync::Notify::new());
    if !mirrors.is_empty() {
        for (hardware, viewer) in mirrors.iter() {
            let (listener, port, speaker_token, input_token) = mirror_listeners.remove(hardware)
                .expect("each mirror listener was bound before committing startup");
            let mut video_relay = None;
            let mut role_targets = None;
            // A stable forward is reusable across switches only while the
            // managed ADB watch can invalidate it on a server replacement.
            if adb_server::managed_default() {
                match bind_mirror_listener(video_port, input_port, slot_count).await
                    .and_then(|video| {
                        let targets = match file_cfg.tablets[hardware].apk_role_managed {
                            Some(true) => match role_relay::RoleTargets::from_listeners(&video, &listener) {
                                Ok(targets) => Some(targets),
                                Err(error) => {
                                    warn!(%hardware, "Could not retain display-role mirror listeners: {error:#}");
                                    None
                                }
                            },
                            _ => None,
                        };
                        let relay = mirror_video::MirrorVideoRelay::start(video, viewer.token.clone(), shutdown_tx.subscribe())?;
                        Ok((relay, targets))
                    })
                {
                    Ok((relay, targets)) => {
                        video_relay = Some(relay);
                        role_targets = targets;
                    }
                    Err(error) => warn!(%hardware, "Could not bind a fixed mirror video port: {error:#}"),
                }
            }
            // Reserve separate audio identities beyond the display slots.
            // A mirror cannot use its speaker credential against any other port.
            let instance = viewer.instance;
            info!(%hardware, mirror = instance + 1, "Mirror timing identity");
            let (target, target_rx) = watch::channel(None);
            let selection = Arc::new(std::sync::Mutex::new(None));
            let (monitors, monitors_rx) = watch::channel(input::MirrorMonitors::default());
            let (speaker_route, speaker_route_rx) = watch::channel(SpeakerRoute::Unspecified);
            let (codec, codec_rx) = watch::channel(None);
            let video_switch = Arc::new(input::MirrorVideoSwitch::default());
            let control = MirrorControl {
                port,
                video_token: viewer.token.clone(),
                speaker_token: speaker_token.clone(),
                input_token: input_token.clone(),
                selection: selection.clone(),
                monitors,
                target,
                codec,
                speaker_route,
                video_switch: video_switch.clone(),
                video_relay,
                role_targets,
                prefer_preview: file_cfg.tablets[hardware].mirror_preview.unwrap_or(false),
                restart_pending: std::sync::atomic::AtomicBool::new(false),
                device_slot: retained_inputs.remove(&input::handover::Owner::Mirror {
                    hardware: hardware.clone(), instance,
                }).unwrap_or_else(|| input::InputDeviceSlot::new(instance)),
            };
            let device_slot = control.device_slot.clone();
            mirror_controls.insert(hardware.clone(), control);
            let shutdown = shutdown_tx.subscribe();
            let token = viewer.token.clone();
            let latency = viewer.latency.clone();
            let wake = mirror_wake.clone();
            let admission = admission.clone();
            tokio::spawn(async move {
                let config = input::MirrorInputConfig {
                    token, input_token, codec: codec_rx, instance, speaker_token, target: target_rx, selection,
                    monitors: monitors_rx, speaker_route: speaker_route_rx, wake, video_switch, latency,
                };
                if let Err(error) = input::serve_mirror(listener, config, shutdown, device_slot, admission).await {
                    error!("Mirror control server failed: {error:#}");
                }
            });
        }
    } else if !mirror_sources.is_empty() {
        warn!("Tablet mirroring requires session token authentication");
    }
    let extra = ExtraSessionTemplate {
        slot_count,
        server_options,
        server_settings,
        assigned_tablets,
        evdi_cards,
        input_slots: input_slots.clone(),
        camera_sync_routes,
        primary_speaker_route,
        admission: admission.clone(),
        pointer_handoff: file_cfg.pointer_handoff,
        mirror_sources,
        mirror_controls,
        mirror_wake,
        primary_card: card_rx,
        mirrors,
        preview_video_port,
        high_quality_preview,
        cli_rates: CliRates {
            fps: cli.fps,
            bitrate: cli.bitrate,
            quality: cli.quality,
            stream_scale: cli.stream_scale,
            tablet_software_avc,
            tablet_hevc_vaapi,
        },
        cap_template: capture::CaptureConfig {
            helper_path: find_helper(&cli.helper),
            edid_path: None,
            encoder: encoder.clone(),
            fps,
            panel_fps: None,
            bitrate,
            width,
            height,
            quality,
            width_mm: edid::DEFAULT_WIDTH_MM,
            height_mm: edid::DEFAULT_HEIGHT_MM,
            stream_scale,
            position: config::Position::parse_or_default(&file_cfg.position),
            ten_bit: file_cfg.ten_bit,
            instance: 0,
            card: None,
        },
        video_port,
        input_port,
        codec: capture::Codec::from_encoder(&encoder).name().to_string(),
        token: token.clone(),
        media_token,
        app_package,
        mode_tx: mode_tx.clone(),
        shutdown_rx: shutdown_tx.subscribe(),
    };
    let wifi_address = file_cfg.wifi_address.clone();
    let adb_transport = file_cfg.adb_transport.clone();
    let settings_tx_adb = settings_tx.clone();
    let restored = RestoredAdb { primary_display, displays: resumed_displays, listeners: direct_listeners };
    let restart_layout = (normal_start && x11::active())
        .then(|| tokio::spawn(x11::restore_restart_layout(admission)));
    let adb_handle = tokio::spawn(async move {
        adb_monitor(video_port, input_port, auto_launch, tablet_tx, adb_token, relaunch_rx, extra,
            wifi_address, adb_transport, settings_tx_adb, serial_tx, restored).await;
    });
    if let Some(socket) = reload_reply.as_mut() {
        let result = if rolled_back {
            Err(anyhow::anyhow!("The candidate rejected the handover; the previous host resumed"))
        } else {
            Ok(())
        };
        live_rates::reply(socket, result).await;
    }
    drop(reload_reply);

    println!();
    println!("================================================");
    println!("  uscreen daemon running (PID: {})", pid);
    println!("================================================");
    println!("  On your tablet, open the UScreen app");
    println!("  ADB ports will be auto-forwarded if possible.");
    println!("  Otherwise, run:");
    println!("    adb reverse tcp:8890 tcp:8890");
    println!("    adb reverse tcp:8891 tcp:8891");
    println!("================================================");
    println!();

    // `uscreen stop` (and the GUI) send SIGTERM, not SIGINT — without a
    // handler for it, the kernel kills the process with its default
    // disposition and none of our cleanup (which is what kills the
    // evdi_helper/ffmpeg children via kill_on_drop) ever runs, orphaning
    // them to fight over the shared FIFO with the next daemon that starts.
    // Keep requests separate from capture teardown so placement can quiesce
    // before any helper disconnects its monitor.
    tokio::select! {
        _ = signal::ctrl_c() => {}
        _ = sigterm.recv() => {}
        Ok(_) = tray_quit_rx.wait_for(|requested| *requested) => {}
    }
    info!("Shutting down...");

    if restart_layout.is_some() || x11::active() {
        x11::prepare_daemon_shutdown(restart_layout).await;
    }

    // Ask the capture pipeline to wind down, and give it a bounded moment to
    // actually reap its children before pulling the rug out.
    let _ = shutdown_tx.send(true);
    if let Some(handle) = layout_handle {
        handle.abort();
    }
    if tokio::time::timeout(std::time::Duration::from_secs(5), cap_handle)
        .await
        .is_err()
    {
        warn!("Capture pipeline did not stop within 5s");
    }

    osk::restore().await;

    stream_handle.abort();
    if let Some((_, handle)) = preview { handle.abort(); }
    input_handle.abort();
    adb_handle.abort();
    save_handle.abort();
    mode_save_handle.abort();
    tray_handle.abort();
    if let Some(h) = update_handle {
        h.abort();
    }

    // Clean up PID file
    // Only if it is still ours. Winding down takes a few seconds, and a
    // daemon started in the meantime has already written its own PID here;
    // deleting that leaves the new daemon untracked - doctor calls it an
    // orphan and `uscreen stop` can no longer find it.
    remove_pid_file_if_ours(&pid_path, pid);

    info!("uscreen daemon stopped");
    Ok(())
}

fn other_daemons() -> Vec<u32> {
    let Ok(entries) = std::fs::read_dir("/proc") else { return Vec::new() };
    entries.flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse().ok())
        .filter(|pid| is_daemon(*pid))
        .collect()
}

fn is_daemon(pid: u32) -> bool {
    if pid == std::process::id() {
        return false;
    }
    let Some(base) = daemon_process::uscreen_proc(pid) else { return false };
    let Ok(cmdline) = std::fs::read(base.join("cmdline")) else { return false };
    // Procfs appends a NUL after the final argument. Interior empty arguments
    // still count, for example an explicit empty option value.
    let Some(args) = cmdline.strip_suffix(b"\0") else { return false };
    let args = args.split(|byte| *byte == 0).map(std::ffi::OsStr::from_bytes);
    matches!(Cli::try_parse_from(args), Ok(Cli { command: None | Some(Commands::Start { .. }), .. }))
}

fn read_daemon_pid(pid_path: &Path) -> Option<u32> {
    std::fs::read_to_string(pid_path).ok()?.trim().parse().ok()
}

fn same_daemon_home(pid: u32) -> bool {
    let Ok(env) = std::fs::read(format!("/proc/{pid}/environ")) else { return false };
    let home = env.split(|byte| *byte == 0).find_map(|entry| entry.strip_prefix(b"HOME="));
    home == std::env::var_os("HOME").as_deref().map(OsStrExt::as_bytes)
}

fn daemon_pids() -> Vec<u32> {
    if let Some(pid) = read_daemon_pid(&get_pid_path()).filter(|pid| is_daemon(*pid) && same_daemon_home(*pid)) {
        return vec![pid];
    }
    other_daemons().into_iter().filter(|pid| same_daemon_home(*pid)).collect()
}

fn remove_pid_file_if_ours(pid_path: &Path, pid: u32) {
    if read_daemon_pid(pid_path) == Some(pid) {
        let _ = std::fs::remove_file(pid_path);
    }
}

fn get_pid_path() -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_default();
    PathBuf::from(format!("{}/.local/share/uscreen/uscreen.pid", home))
}

/// Resolve the helper binary.
///
/// An explicitly given `--helper` always wins. It used to lose to the copy in
/// `~/.local/bin`, so a freshly built helper was silently ignored in favour of
/// whatever was last installed — the kind of thing that costs an afternoon.
fn find_helper(path: &std::path::Path) -> PathBuf {
    let home = std::env::var("HOME").unwrap_or_default();

    if path.exists() {
        if let Ok(canon) = path.canonicalize() {
            return canon;
        }
        return path.to_path_buf();
    }

    // The helper that belongs to *this* install first, derived from where
    // this binary lives: next to it (install.sh puts both in ~/.local/bin),
    // or ../lib/uscreen and ../lib64/uscreen (packages put uscreen in
    // /usr/bin and the helper under /usr/lib*/uscreen). Only then the
    // generic locations. A packaged /usr/bin/uscreen must never pick up a
    // stale ~/.local/bin/evdi_helper left by an earlier install.sh - one
    // built against the old, too-short evdi header, say.
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            candidates.push(dir.join("evdi_helper"));
            if let Some(prefix) = dir.parent() {
                candidates.push(prefix.join("lib/uscreen/evdi_helper"));
                candidates.push(prefix.join("lib64/uscreen/evdi_helper"));
                candidates.push(prefix.join("libexec/uscreen/evdi_helper"));
            }
        }
    }
    candidates.extend(
        [
            format!("{}/.local/bin/evdi_helper", home),
            "/usr/lib/uscreen/evdi_helper".to_string(),
            "/usr/lib64/uscreen/evdi_helper".to_string(),
            "/usr/libexec/uscreen/evdi_helper".to_string(),
            "/usr/local/lib/uscreen/evdi_helper".to_string(),
        ]
        .into_iter()
        .map(PathBuf::from),
    );
    for p in candidates {
        if p.exists() {
            return p;
        }
    }

    let alt = PathBuf::from("host/evdi/evdi_helper");
    if alt.exists() {
        if let Ok(canon) = alt.canonicalize() {
            return canon;
        }
        return alt;
    }

    if let Ok(exe) = std::env::current_exe() {
        let mut dir = exe.parent();
        for _ in 0..5 {
            if let Some(d) = dir {
                let from_exe = d.join("host").join("evdi").join("evdi_helper");
                if from_exe.exists() {
                    if let Ok(canon) = from_exe.canonicalize() {
                        return canon;
                    }
                    return from_exe;
                }
                dir = d.parent();
            } else {
                break;
            }
        }
    }

    path.to_path_buf()
}

fn handover_input_owners(slots: u32, mirrors: &[String]) -> Vec<input::handover::Owner> {
    let first_mirror = slots.max(1);
    (0..first_mirror).map(|slot| input::handover::Owner::Display { slot })
        .chain(mirrors.iter().enumerate().map(|(index, hardware)| input::handover::Owner::Mirror {
            hardware: hardware.clone(),
            instance: first_mirror + index as u32,
        })).collect()
}

fn display_gate(
    mut tablet: watch::Receiver<bool>, mut mode: watch::Receiver<bool>,
) -> (watch::Receiver<bool>, tokio::task::JoinHandle<()>) {
    let active = *tablet.borrow() && !*mode.borrow();
    let (gate, receiver) = watch::channel(active);
    let task = tokio::spawn(async move {
        loop {
            let present = *tablet.borrow_and_update();
            let pen_only = *mode.borrow_and_update();
            let active = present && !pen_only;
            gate.send_if_modified(|previous| replace_if_different(previous, active));
            tokio::select! {
                _ = gate.closed() => break,
                r = tablet.changed() => if r.is_err() { break },
                r = mode.changed() => if r.is_err() { break },
            }
        }
    });
    (receiver, task)
}

struct DirectListeners {
    video: tokio::net::TcpListener,
    input: tokio::net::TcpListener,
}

impl DirectListeners {
    async fn bind(video_port: u16, input_port: u16) -> Result<Self> {
        use tokio::net::TcpListener;
        let (video, input) = tokio::try_join!(
            TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, video_port)),
            TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, input_port)),
        ).with_context(|| format!("Bind resumed video port {video_port} and input port {input_port}"))?;
        Ok(Self { video, input })
    }
}

struct RestoredAdb {
    primary_display: Option<daemon_handover::Display>,
    displays: HashMap<u32, daemon_handover::ActiveDisplay>,
    listeners: HashMap<u32, DirectListeners>,
}

/// Keeps watching for the tablet. On every (re)connect: set up reverse port
/// forwarding and optionally launch the UScreen app — plug in and it works.
///
/// Presence is published on `tablet_tx` so the capture manager can bring the
/// virtual display up and down along with the tablet.
/// Everything needed to bring up a pipeline for a second (third, ...)
/// tablet on demand. The first tablet is wired at startup like it always
/// was; these are spawned when another serial shows up and torn down when
/// it goes.
struct ExtraSessionTemplate {
    slot_count: u32,
    server_options: daemon_handover::ServerOptions,
    server_settings: daemon_handover::ServerSettings,
    assigned_tablets: watch::Sender<Vec<u32>>,
    evdi_cards: Vec<u32>,
    input_slots: Vec<input::InputDeviceSlot>,
    camera_sync_routes: Vec<watch::Sender<Option<CameraSyncRoute>>>,
    primary_speaker_route: watch::Sender<SpeakerRoute>,
    admission: admission::Admission,
    pointer_handoff: bool,
    mirror_sources: std::collections::HashMap<String, String>,
    mirror_controls: std::collections::HashMap<String, MirrorControl>,
    mirror_wake: Arc<tokio::sync::Notify>,
    primary_card: watch::Receiver<Option<u32>>,
    mirrors: stream::MirrorViewers,
    preview_video_port: Option<EvdiPreviewPorts>,
    high_quality_preview: bool,
    cli_rates: CliRates,
    cap_template: capture::CaptureConfig,
    video_port: u16,
    input_port: u16,
    codec: String,
    token: Option<String>,
    media_token: Option<String>,
    app_package: String,
    mode_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
}

struct MirrorControl {
    port: u16,
    video_token: String,
    speaker_token: String,
    input_token: String,
    selection: Arc<std::sync::Mutex<Option<input::MirrorSelection>>>,
    monitors: watch::Sender<input::MirrorMonitors>,
    target: watch::Sender<Option<input::MirrorTarget>>,
    codec: watch::Sender<Option<capture::Codec>>,
    speaker_route: watch::Sender<SpeakerRoute>,
    video_switch: Arc<input::MirrorVideoSwitch>,
    video_relay: Option<mirror_video::MirrorVideoRelay>,
    role_targets: Option<role_relay::RoleTargets>,
    prefer_preview: bool,
    // A failed ADB operation after force-stop must not strand a manually opened
    // mirror. MirrorControl is keyed by hardware, including across handoffs.
    restart_pending: std::sync::atomic::AtomicBool,
    device_slot: input::InputDeviceSlot,
}

impl MirrorControl {
    fn role_credentials(&self, hardware: &str) -> RoleBackendCredentials {
        RoleBackendCredentials {
            hardware: hardware.to_owned(),
            video: self.video_token.clone(),
            input: self.input_token.clone(),
            media: self.speaker_token.clone(),
        }
    }

    fn route(&self, source: &MirrorSource<'_>, transport_id: Option<u64>, on_pan: bool) -> MirrorRoute {
        let forward_port = self.video_relay.as_ref()
            .filter(|relay| on_pan && source.on_demand && transport_id.is_some() && relay.available())
            .map_or(source.video_port, |relay| relay.port);
        MirrorRoute { video_port: source.video_port, forward_port, transport_id, codec: source.codec }
    }

    fn clear_video_relay(&self) {
        if let Some(relay) = &self.video_relay {
            relay.clear();
        }
    }

    fn finish_warm_switch(&self, route: MirrorRoute, speaker_route: SpeakerRoute, target: Option<input::MirrorTarget>) {
        self.set_codec(Some(route.codec));
        self.restart_pending.store(false, std::sync::atomic::Ordering::Relaxed);
        self.set_speaker_route(speaker_route);
        self.target.send_if_modified(|current| replace_if_different(current, target));
    }

    fn set_codec(&self, codec: Option<capture::Codec>) {
        self.codec.send_if_modified(|current| replace_if_different(current, codec));
    }

    fn set_speaker_route(&self, route: SpeakerRoute) {
        self.speaker_route.send_if_modified(|current| replace_if_different(current, route));
    }

    fn restart_pending(&self) -> bool {
        self.restart_pending.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn can_route(&self, app_available: bool) -> bool {
        app_available || self.restart_pending()
    }

    async fn stop_for_rebind(&self, serial: &str, package: &str) -> bool {
        // A failed or timed-out shell acknowledgement may follow a real stop.
        self.restart_pending.store(true, std::sync::atomic::Ordering::Relaxed);
        // Verify exit on the device in the same shell round trip. The decoder
        // has to stop reconnecting before the host removes its old route.
        let stop = format!(
            "am force-stop {package} || exit $?; \
             for attempt in 1 2 3 4 5; do \
               if pidof {package} >/dev/null; then sleep 0.05; \
               elif [ $? -eq 1 ]; then exit 0; else exit 1; fi; \
             done; exit 1"
        );
        if matches!(adb_shell_query(serial, &[&stop]).await, Some((0, _))) {
            self.set_codec(None);
            true
        } else {
            warn!(%serial, "Could not stop tablet mirror for an ADB route change");
            false
        }
    }
}

#[derive(Clone)]
struct MirrorSource<'a> {
    name: &'a str,
    video_port: u16,
    target: Option<input::MirrorTarget>,
    on_demand: bool,
    codec: capture::Codec,
}

#[derive(Clone, Copy)]
struct EvdiPreviewPorts {
    constrained: u16,
    high_quality: Option<u16>,
}

impl EvdiPreviewPorts {
    fn for_transport(self, high_quality: bool) -> u16 {
        if high_quality { self.high_quality.unwrap_or(self.constrained) } else { self.constrained }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MirrorRoute {
    video_port: u16,
    forward_port: u16,
    transport_id: Option<u64>,
    codec: capture::Codec,
}

impl MirrorRoute {
    fn same_transport(self, other: Self) -> bool {
        self.transport_id.is_some() && self.transport_id == other.transport_id
    }

    fn can_switch_warm(self, other: Self) -> bool {
        self.codec == other.codec && self.same_transport(other)
    }
}

async fn bind_mirror_listener(video_port: u16, input_port: u16, slot_count: u32) -> Result<tokio::net::TcpListener> {
    loop {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
        let port = listener.local_addr()?.port();
        if !(0..slot_count.max(1)).any(|slot| {
            let offset = 2 * slot as u16;
            port == video_port + offset || port == input_port + offset
        }) {
            return Ok(listener);
        }
    }
}

/// One extra tablet's running pipeline.
struct ExtraSession {
    instance: u32,
    hardware: String,
    card: watch::Receiver<Option<u32>>,
    speaker_route: watch::Sender<SpeakerRoute>,
    /// This tablet's own settings, so its remembered panel can be applied to
    /// it and whatever it reports can be written back under its serial.
    settings_tx: watch::Sender<capture::EncoderSettings>,
    tablet_tx: watch::Sender<bool>,
    relaunch_rx: watch::Receiver<()>,
    relaunch_backoff: RelaunchBackoff,
    stop_tx: watch::Sender<bool>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
    video_port: u16,
    preview_video_port: Option<EvdiPreviewPorts>,
    input_port: u16,
    #[allow(dead_code)] // Consumed by the role transaction, not the legacy ADB attach path.
    role_backend: Option<RoleBackend>,
}

/// Keep the same device-specific credentials as the authorized mirror across
/// the stable relay. A staged role must never use the shared direct tokens.
struct RoleBackendCredentials {
    hardware: String,
    video: String,
    input: String,
    media: String,
}

impl RoleBackendCredentials {
    fn belongs_to(&self, hardware: &str) -> bool {
        let tokens = [&self.video, &self.input, &self.media];
        self.hardware == hardware
            && tokens.iter().all(|token| token.len() == 64 && token.bytes().all(|byte|
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
            && self.video != self.input && self.video != self.media && self.input != self.media
    }
}

#[allow(dead_code)] // Consumed by the role transaction, not normal capture.
struct RoleBackend {
    credentials: RoleBackendCredentials,
    targets: role_relay::RoleTargets,
    packets: broadcast::WeakSender<capture::VideoPacket>,
    sessions: Arc<stream::VideoSessions>,
}

impl RoleBackend {
    #[allow(dead_code)]
    async fn probe(&self) -> Result<stream::RoleVideoProbe> {
        let packets = self.packets.upgrade().context("Role capture packet source stopped")?.subscribe();
        stream::RoleVideoProbe::connect(self.targets.video_port(), &self.credentials.video,
            packets, self.sessions.clone()).await
    }
}

impl ExtraSession {
    async fn stop(mut self) {
        self.stop_tx.send_replace(true);
        // Wait for the capture teardown and for the old listeners and their
        // clients to go away before this slot can be assigned again.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        for task in &mut self.tasks {
            if tokio::time::timeout_at(deadline, &mut *task).await.is_err() {
                warn!("Tablet slot {} did not shut down within 5s; cancelling task", self.instance + 1);
                task.abort();
                let _ = task.await;
            }
        }
    }
}

impl Drop for ExtraSession {
    fn drop(&mut self) {
        // The stopped session normally reaps its own tasks. If the owner
        // cancels while draining, dropping a JoinHandle would detach it.
        self.stop_tx.send_replace(true);
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Bring up capture, stream and input for tablet number `instance`.
/// Ports are the base ports plus 2 per instance; the tablet side keeps
/// using 8890/8891, since `adb reverse` maps them per device.
fn spawn_extra_session(
    t: &ExtraSessionTemplate, instance: u32, hardware: &str,
    resumed: Option<(daemon_handover::ActiveDisplay, DirectListeners)>,
) -> Option<ExtraSession> {
    start_prepared_extra_session(prepare_extra_session(t, instance, hardware, resumed)?)
}

struct PreparedExtraSession<'a> {
    template: &'a ExtraSessionTemplate,
    hardware: String,
    config: capture::CaptureConfig,
    capture: capture::CaptureManager,
    settings: watch::Sender<capture::EncoderSettings>,
    listeners: Option<DirectListeners>,
    role_backend: Option<(RoleBackendCredentials, role_relay::RoleTargets, bool)>,
}

fn prepare_extra_session<'a>(
    t: &'a ExtraSessionTemplate, instance: u32, hardware: &str,
    resumed: Option<(daemon_handover::ActiveDisplay, DirectListeners)>,
) -> Option<PreparedExtraSession<'a>> {
    let mut cfg = t.cap_template.clone();
    cfg.instance = instance;
    // The slot-to-card mapping stays the same for the lifetime of the daemon.
    cfg.card = Some(*t.evdi_cards.get(instance as usize)?);
    let defaults = capture::EncoderSettings {
        encoder: cfg.encoder.clone(),
        tablet_software_avc: false,
        tablet_hevc_vaapi: false,
        fps: cfg.fps,
        fps_choice: cfg.fps,
        fps_global_auto: false,
        panel_fps: None,
        bitrate: cfg.bitrate,
        width: cfg.width,
        height: cfg.height,
        quality: cfg.quality,
        width_mm: cfg.width_mm,
        height_mm: cfg.height_mm,
        stream_scale: cfg.stream_scale,
        requested_fps: Default::default(),
        requested_bitrate: Default::default(),
    };
    let (settings, prepared, listeners) = resumed.map_or((defaults, None, None), |(active, listeners)| {
        capture::CaptureManager::seed_capture_settings(&mut cfg, &active.display.settings);
        (active.display.settings, Some(active.capture), Some(listeners))
    });
    let (settings, _) = watch::channel(settings);
    let mut cap = capture::CaptureManager::new(cfg.clone(), t.assigned_tablets.subscribe());
    if let Some(prepared) = prepared {
        cap.adopt_prepared(prepared).expect("preflight verified the resumed display and capture card");
    }
    Some(PreparedExtraSession { template: t, hardware: hardware.to_owned(), config: cfg, capture: cap,
        settings, listeners, role_backend: None })
}

impl PreparedExtraSession<'_> {
    /// The role actor holds the selected slot and admission until it
    /// publishes or aborts the transaction. This transfers its already
    /// running helper and matched listeners to the ordinary slot owner.
    #[allow(dead_code)]
    fn start_staged(mut self, listeners: DirectListeners, credentials: RoleBackendCredentials,
        admission: &tokio::sync::OwnedRwLockReadGuard<()>) -> Result<ExtraSession> {
        let instance = self.config.instance;
        let settings = self.settings.borrow().clone();
        let lease = self.capture.staged_role_capture(&settings)?;
        anyhow::ensure!(self.listeners.is_none() && lease.instance == instance
            && Some(lease.card) == self.config.card, "The staged capture belongs to another display slot");
        capture::CaptureManager::seed_capture_settings(&mut self.config, &settings);
        self.start_with_role_listeners(listeners, credentials, admission, true)
    }

    #[allow(dead_code)] // Cold reopen of a durably committed role by the ADB owner.
    fn start_with_role_listeners(mut self, listeners: DirectListeners, credentials: RoleBackendCredentials,
        admission: &tokio::sync::OwnedRwLockReadGuard<()>, attached: bool) -> Result<ExtraSession> {
        let instance = self.config.instance;
        anyhow::ensure!(self.listeners.is_none(), "This role slot already has a listener pair");
        let expected = [
            self.template.video_port + 2 * instance as u16,
            self.template.input_port + 2 * instance as u16,
        ];
        let bound = [listeners.video.local_addr()?, listeners.input.local_addr()?];
        anyhow::ensure!(bound[0] != bound[1] && bound.iter().zip(expected).all(|(address, port)|
            *address == (std::net::Ipv4Addr::LOCALHOST, port).into()),
            "The staged listeners belong to another display slot");
        anyhow::ensure!(!*self.template.shutdown_rx.borrow() && !*self.template.mode_tx.borrow()
            && self.template.admission.permits(admission),
            "The role slot was stopped before handoff");
        anyhow::ensure!(self.template.server_settings.require_token && credentials.belongs_to(&self.hardware),
            "The staged role requires its own tablet credentials");
        let targets = role_relay::RoleTargets::from_listeners(&listeners.video, &listeners.input)?;
        self.listeners = Some(listeners);
        self.role_backend = Some((credentials, targets, attached));
        start_prepared_extra_session(self).context("The staged role lost its slot bindings")
    }
}

fn start_prepared_extra_session(prepared: PreparedExtraSession<'_>) -> Option<ExtraSession> {
    let PreparedExtraSession { template: t, hardware, config: cfg, capture: mut cap,
        settings: settings_tx, listeners, role_backend } = prepared;
    let instance = cfg.instance;
    let video_port = t.video_port + 2 * instance as u16;
    let input_port = t.input_port + 2 * instance as u16;
    let attached = role_backend.as_ref().map_or(listeners.is_some(), |(_, _, attached)| *attached);
    let settings_rx = settings_tx.subscribe();
    let settings_tx_keep = settings_tx.clone();
    let card_rx = cap.card_rx();
    let preview_size_rx = cap.stream_size_rx();
    let preview_producer_rx = cap.preview_producer_rx();
    let latency = cap.latency_tracker();
    let (relaunch, relaunch_rx) = watch::channel(());
    let (video_token, input_token, media_token) = match role_backend.as_ref() {
        Some((credentials, _, _)) => (Some(credentials.video.clone()), Some(credentials.input.clone()), Some(credentials.media.clone())),
        None => (t.token.clone(), t.token.clone(), t.media_token.clone()),
    };
    let sessions = cap.video_sessions();
    let stream_srv = stream::StreamServer::new(
        stream::StreamConfig {
            video_port, token: video_token, mirrors: t.mirrors.clone(), settings: Some(settings_rx.clone()),
        },
        sessions.clone(),
        cap.idr_request_flag(),
    );
    let (speaker_route, speaker_rx) = watch::channel(SpeakerRoute::Unspecified);
    let input_srv = input::InputServer::new(
        input::InputConfig {
            port: input_port,
            instance,
            token: input_token,
            media_token,
            speaker_route: Some(speaker_rx),
            camera_sync_route: Some(t.camera_sync_routes.get(instance as usize)?.subscribe()),
            codec: t.codec.clone(),
            virtual_width: cfg.width,
            virtual_height: cfg.height,
            pointer_handoff: t.pointer_handoff,
        },
        Some(settings_tx),
        t.mode_tx.clone(),
        latency,
        relaunch,
        card_rx.clone(),
        t.input_slots.get(instance as usize)?.clone(),
        t.admission.clone(),
    );

    let (tablet_tx, tablet_rx) = watch::channel(attached);
    let (gate_rx, gate_task) = display_gate(tablet_rx, t.mode_tx.subscribe());
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut tasks = vec![gate_task];
    let preview_video_port = preview::PreviewServer::start(
        instance, &t.mirrors, preview_size_rx, preview_producer_rx, stop_rx.clone(), t.admission.clone(), t.high_quality_preview,
    ).map(|(port, task)| {
        tasks.push(task);
        port
    });
    let (video_tx, _) = broadcast::channel(stream::VIDEO_QUEUE_CAPACITY);
    let video_rx = video_tx.subscribe();
    let role_backend = role_backend.map(|(credentials, targets, _)| RoleBackend {
        credentials, targets, packets: video_tx.downgrade(), sessions,
    });
    // Either the whole daemon stopping or this session being torn down
    // must wind the capture pipeline down cleanly.
    let mut daemon_stop = t.shutdown_rx.clone();
    let daemon_stop_tx = stop_tx.clone();
    let mut stop_rx_c = stop_rx.clone();
    tasks.push(tokio::spawn(async move {
        tokio::select! {
            _ = daemon_stop.wait_for(|stop| *stop) => {
                let _ = daemon_stop_tx.send(true);
            }
            _ = stop_rx_c.wait_for(|stop| *stop) => {}
        }
    }));
    let cap_stop_rx = stop_rx.clone();
    let capture_admission = t.admission.clone();
    tasks.push(tokio::spawn(async move {
        if let Err(e) = cap.stream_frames(video_tx, settings_rx, gate_rx, cap_stop_rx, capture_admission).await {
            error!("Capture manager {} failed: {}", instance, e);
        }
    }));
    let stream_stop = stop_rx.clone();
    let (video_listener, input_listener) = listeners.map_or(
        (None, None), |listeners| (Some(listeners.video), Some(listeners.input)),
    );
    tasks.push(tokio::spawn(async move {
        if let Err(e) = stream_srv.run(video_rx, stream_stop, video_listener).await {
            error!("Stream server {} failed: {}", instance, e);
        }
    }));
    tasks.push(tokio::spawn(async move {
        if let Err(e) = input_srv.run(stop_rx, input_listener).await {
            error!("Input server {} failed: {}", instance, e);
        }
    }));
    info!(
        "Tablet slot {} ready: video port {}, input port {}{}",
        instance + 1,
        video_port,
        input_port,
        cfg.card.map(|c| format!(", EVDI card{}", c)).unwrap_or_default()
    );
    Some(ExtraSession {
        card: card_rx,
        instance,
        hardware,
        speaker_route,
        tablet_tx,
        relaunch_rx,
        relaunch_backoff: RelaunchBackoff::default(),
        stop_tx,
        tasks,
        video_port,
        preview_video_port,
        input_port,
        role_backend,
        settings_tx: settings_tx_keep,
    })
}

fn save_extra_settings(session: &ExtraSession, cli: &CliRates) {
    let mut rx = session.settings_tx.subscribe();
    let mut previous = rx.borrow_and_update().clone();
    let hardware = session.hardware.clone();
    let cli_fps_override = cli.fps.is_some();
    let cli_bitrate_override = cli.bitrate.is_some();
    tokio::spawn(async move {
        while rx.changed().await.is_ok() {
            let settings = rx.borrow_and_update().clone();
            if settings.width == 0 || settings.height == 0 {
                continue;
            }
            let serial = hardware.clone();
            let current = settings.clone();
            let before = previous.clone();
            if let Err(error) = config::FileConfig::update_async(move |cfg| {
                let p = cfg.tablets.entry(serial).or_default();
                save_tablet_rates(p, &current, &before, cli_fps_override, cli_bitrate_override);
                p.width = current.width;
                p.height = current.height;
                if current.width_mm > 0 && current.height_mm > 0 {
                    p.width_mm = current.width_mm;
                    p.height_mm = current.height_mm;
                }
            }).await {
                warn!("Failed to persist tablet settings: {error:#}");
            } else {
                previous = settings;
            }
        }
    });
}

const RELAUNCH_WAIT: Duration = Duration::from_secs(5);
const RELAUNCH_WAIT_MAX: Duration = Duration::from_secs(600);
// ADB can report neither transport briefly while enumerating the other one.
// Moving a cable can take longer than a short ADB reconnect, especially when
// the other USB port has to enumerate the tablet again.
const TRANSPORT_GRACE: Duration = Duration::from_secs(15);

const WIFI_DISPLAY_GRACE: Duration = Duration::from_secs(60);

fn within_transport_grace(now: Instant, since: Instant, verified_wifi: bool) -> bool {
    now.duration_since(since) < if verified_wifi { WIFI_DISPLAY_GRACE } else { TRANSPORT_GRACE }
}

fn is_verified_wlan_alias(serial: &str, link: Option<&bluetooth::AdbLink>) -> bool {
    !is_fake_serial(serial) && (serial.contains("._adb-tls-connect._tcp")
        || matches!(link, Some(bluetooth::AdbLink::NonPan)))
}

struct ConfirmedRoleTransport {
    key: (String, u64, u64),
    verified_wifi: bool,
}

impl ConfirmedRoleTransport {
    fn late_wlan_return(&self, alias: &str, missing_since: Option<&Instant>, now: Instant) -> bool {
        self.verified_wifi && is_network_serial(alias) && !is_fake_serial(alias)
            && missing_since.is_some_and(|&since| !within_transport_grace(now, since, true))
    }
}

// Leave a late returning owner out for one reconciliation, so normal detach
// completes before the tablet is admitted again.
fn filter_wlan_handoff_candidates(
    candidates: &mut Vec<String>,
    owners: &HashMap<String, String>,
    identities: &HashMap<String, String>,
    missing: &HashMap<String, Instant>,
    now: Instant,
) {
    if owners.is_empty() {
        return;
    }
    candidates.retain(|serial| {
        if !is_network_serial(serial) || is_fake_serial(serial) {
            return true;
        }
        identities.get(serial).is_some_and(|identity| !owners.iter().any(|(old, owner)| {
            owner == identity && missing.get(old).is_some_and(|&since| !within_transport_grace(now, since, true))
        }))
    });
}

#[cfg(test)]
#[test]
fn wifi_alias_requires_current_identity_and_respects_first_loss() {
    let old = "adb-5bd76a8e-random._adb-tls-connect._tcp";
    let new = "192.168.66.54:50204";
    let start = Instant::now();
    let owners = HashMap::from([(old.to_owned(), "5bd76a8e".to_owned())]);
    let missing = HashMap::from([(old.to_owned(), start)]);
    let verified = HashMap::from([(new.to_owned(), "5bd76a8e".to_owned())]);
    for (second, ids, allowed) in [(3, &HashMap::new(), false), (59, &verified, true), (60, &verified, false)] {
        let mut candidates = vec![new.to_owned()];
        filter_wlan_handoff_candidates(&mut candidates, &owners, ids, &missing, start + Duration::from_secs(second));
        assert_eq!(pick_device(&candidates, Some(old), |_| Some(0), |_| true).is_some(), allowed);
    }
}

#[cfg(test)]
#[test]
fn wifi_port_change_keeps_display_for_sixty_seconds() {
    let start = Instant::now();
    for seconds in [3, 20, 59] {
        assert!(within_transport_grace(start + Duration::from_secs(seconds), start, true), "{seconds}s");
    }
    assert!(!within_transport_grace(start + Duration::from_secs(60), start, true));
    assert!(!within_transport_grace(start + Duration::from_secs(15), start, false));
}

#[test]
fn role_wlan_port_change_admits_early_return_and_usb_handoff() {
    let start = Instant::now();
    let role = ConfirmedRoleTransport {
        key: ("192.168.66.54:50204".into(), 1, 2),
        verified_wifi: true,
    };
    let late = start + WIFI_DISPLAY_GRACE;
    assert!(!role.late_wlan_return("192.168.66.54:50321", Some(&start), late - Duration::from_secs(1)));
    assert!(role.late_wlan_return("192.168.66.54:50321", Some(&start), late));
    assert!(!role.late_wlan_return("12345", Some(&start), late));
}

struct RelaunchBackoff {
    last: Option<Instant>,
    delay: Duration,
}

impl Default for RelaunchBackoff {
    fn default() -> Self {
        Self { last: None, delay: RELAUNCH_WAIT }
    }
}

impl RelaunchBackoff {
    fn ready_at(&self, now: Instant) -> bool {
        self.last.is_none_or(|last| now.duration_since(last) >= self.delay)
    }

    fn record_attempt(&mut self, now: Instant) -> Duration {
        self.last = Some(now);
        self.delay = (self.delay * 2).min(RELAUNCH_WAIT_MAX);
        self.delay
    }

    // A watch channel coalesces requests for this slot and keeps their
    // version when another slot wins the select. Consume requests during
    // the cooldown here so they do not trigger a device scan.
    async fn wait_for_request(&self, requests: &mut watch::Receiver<()>) {
        while requests.changed().await.is_ok() {
            if self.ready_at(Instant::now()) {
                return;
            }
        }
        std::future::pending().await
    }
}

async fn app_scan_or_live_change<T>(
    wake: &tokio::sync::Notify,
    switch_waiting: impl Fn() -> bool,
    standby_changed: impl std::future::Future<Output = ()>,
    scan: impl std::future::Future<Output = T>,
    finishing_deferred_scan: bool,
) -> Option<T> {
    if finishing_deferred_scan {
        return Some(scan.await);
    }
    let wait_for_switch = async {
        while !switch_waiting() {
            wake.notified().await;
        }
    };
    tokio::select! {
        biased;
        _ = standby_changed => None,
        _ = wait_for_switch => None,
        result = scan => Some(result),
    }
}

/// Keeps watching for tablets. The first serial seen gets the pipeline wired
/// at startup; with max_tablets > 1, further serials each get a pipeline of
/// their own for as long as they stay attached.
///
/// Presence is published on `tablet_tx` so the capture manager can bring the
/// virtual display up and down along with the tablet.
#[allow(clippy::too_many_arguments)]
async fn adb_monitor(
    video_port: u16,
    input_port: u16,
    auto_launch: bool,
    tablet_tx: watch::Sender<bool>,
    token: Option<String>,
    mut relaunch_rx: watch::Receiver<()>,
    extra: ExtraSessionTemplate,
    // `ip:port` remembered by `uscreen wifi`, or empty.
    wifi_address: String,
    // `auto`, `usb` or `wifi`; see `select_devices`.
    adb_transport: String,
    settings_tx: watch::Sender<capture::EncoderSettings>,
    serial_tx: watch::Sender<Option<String>>,
    mut restored: RestoredAdb,
) {
    let mut current = restored.primary_display.take().map(|display| display.serial);
    // Count token redeliveries for the old-app warning on the primary slot.
    let mut relaunches: u32 = 0;
    let mut relaunch_backoff = RelaunchBackoff::default();
    // Polls since the app process was last checked. A tablet that is plugged
    // in but whose app has gone (swiped out of recents, killed by Android to
    // free memory, crashed) used to stay a blank screen until the cable was
    // pulled and put back; now the app comes back by itself. Checked every
    // fifth poll, so a missing app costs one `adb shell` every ten seconds.
    let mut polls_since_check: u32 = 0;
    const APP_CHECK_EVERY: u32 = 5;
    // Said once per disappearance, not every ten seconds.
    let mut wifi_announced = false;
    // Further tablets, by serial.
    let mut extras = HashMap::with_capacity(restored.displays.len());
    for (instance, active) in restored.displays {
        let hardware = active.display.hardware.clone();
        let serial = active.display.serial.clone();
        let listeners = restored.listeners.remove(&instance)
            .expect("preflight bound both listeners for this display");
        let session = spawn_extra_session(&extra, instance, &hardware, Some((active, listeners)))
            .expect("preflight verified the resumed display and slot");
        save_extra_settings(&session, &extra.cli_rates);
        extras.insert(serial, session);
    }
    // Persist the verified WLAN owner across incomplete ADB listings. The probe
    // cache itself must still be invalidated when the ADB transport changes.
    let mut wlan_owners: HashMap<String, String> = HashMap::new();
    let mut missing_since = std::collections::HashMap::new();
    let mut usb_slots = usb_slot_presence::UsbSlotPresence::default();
    let mut retry_forwarding = std::collections::HashSet::new();
    let mut handoff_launches = HashMap::new();
    let mut next_handoff_id = 1u64;
    let mut role_owners = HashMap::new();
    let mut role_transports: HashMap<String, ConfirmedRoleTransport> = HashMap::new();
    let mut role_missing = HashMap::new();
    let mut revoked_roles = HashSet::new();
    if adb_server::managed_default() && x11::active() {
        let cfg = config::FileConfig::load();
        for (hardware, mirror) in &extra.mirror_controls {
            if mirror.role_targets.is_none() { continue; }
            match display_role::runtime_role::RuntimeRole::load(hardware, &extra.app_package, &cfg) {
                Ok(Some(owner)) => { role_owners.insert(hardware.clone(), owner); }
                Ok(None) => {}
                Err(error) => warn!(%hardware, "Could not read the enrolled display role: {error:#}"),
            }
        }
    }
    let mut mirror_routes: HashMap<String, (String, MirrorRoute)> = HashMap::new();
    let mut host_power = display_standby::HostPower::start();
    let mut standby = display_standby::Controller::default();
    let mut mirror_selections = std::collections::HashMap::new();
    let mut pending_mirror_selections = std::collections::HashMap::new();
    let mut display_slots = std::collections::HashMap::new();
    let mut discovery_hardware: HashSet<_> = extra.mirror_sources.keys().cloned().collect();
    for (serial, profile) in config::FileConfig::load().tablets {
        if profile.mirror_source.is_some() {
            mirror_selections.insert(serial.clone(), profile.mirror_selection);
        }
        if let Some(slot) = profile.display_slot {
            if !is_network_serial(&serial) && !is_fake_serial(&serial) {
                discovery_hardware.insert(serial.clone());
            }
            display_slots.insert(serial, slot);
        }
    }
    if let Some(hardware) = serial_tx.borrow().as_ref() {
        display_slots.insert(hardware.clone(), 0);
    }
    for session in extras.values() {
        display_slots.insert(session.hardware.clone(), session.instance);
    }
    let (mut preview_available, mut desktop_mirrors) = {
        let (result, available) = watch::channel((false, false));
        let (dedup_result, deduplicate) = watch::channel(preview::DesktopDeduplication::default());
        let on_x11 = !extra.mirrors.is_empty() && x11::active();
        if !extra.mirrors.is_empty() {
            tokio::spawn(async move {
                let (x264, x11grab) = tokio::join!(
                    preview::x264_available(),
                    async { on_x11 && preview::x11grab_available().await }
                );
                let _ = result.send((x264, x264 && x11grab));
            });
            if on_x11 {
                // The optional optimisation must not block a PAN route or
                // replace an already running desktop encoder.
                tokio::spawn(async move {
                    let _ = dedup_result.send(preview::desktop_deduplication_available().await);
                });
            }
        }
        let first_desktop = u16::try_from(extra.slot_count.max(1)).ok().and_then(|number| number.checked_add(1));
        (available, desktop_mirror::DesktopMirrors::new(first_desktop, on_x11, deduplicate, extra.admission.clone()))
    };

    let managed_adb = adb_server::managed_default();
    let local_adb = !adb_endpoint::explicitly_configured();
    if !managed_adb && adb_output(adb_server::command().arg("version")).await.is_err() {
        warn!("Could not query the adb version. Check that adb is installed and responding.");
    }

    // Cache network identity for the lifetime of its ADB transport.
    let mut hardware_ids: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    let mut network_transports = std::collections::HashMap::new();
    let mut mirror_reconnect = MirrorReconnect::default();
    let mut bluetooth_routes = std::collections::HashMap::new();
    let mut app_states = std::collections::HashMap::new();
    let mut last_app_scan = std::time::Instant::now();
    let mut postponed_app_scan = false;
    let mut standby_pending = false;
    let app_package = extra.app_package.as_str();
    let mut adb_unavailable = false;
    let mut adb_server = adb_server::ServerGuard::default();
    let mut adb_events = adb_server::DeviceEvents::start();
    let tracked_adb = adb_events.tracked();
    let mut adb_generation = adb_events.generation();
    const DEVICE_POLL: Duration = Duration::from_secs(2);
    let mut device_poll = tokio::time::interval_at(tokio::time::Instant::now() + DEVICE_POLL, DEVICE_POLL);
    device_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut rate_listener = match live_rates::Listener::bind() {
        Ok(listener) => Some(listener),
        Err(error) => {
            warn!("Live desktop video settings are unavailable: {error:#}");
            None
        }
    };

    loop {
        let fake_tablets = std::env::var("USCREEN_FAKE_TABLET").ok();
        let before_listing = adb_events.generation();
        let listing_started = Instant::now();
        let (restarted, devices) = match adb_server.ensure().await {
            Ok(restarted) => {
                adb_unavailable = false;
                (restarted, adb_devices(managed_adb.then_some(&mut adb_events)).await)
            }
            Err(error) => {
                if !adb_unavailable {
                    warn!("ADB is temporarily unavailable: {error:#}");
                }
                adb_unavailable = true;
                (false, None)
            }
        };
        let generation = adb_events.generation();
        let lost_server = restarted || generation != adb_generation;
        if lost_server && managed_adb {
            usb_slots.server_lost(|serial| {
                (current.as_deref() == Some(serial) || extras.contains_key(serial))
                    && app_states.get(serial) != Some(&Some(false))
            });
        }
        if lost_server || devices.is_none() {
            // A replacement server can reuse a numeric transport ID for the
            // same network address. Recheck identity before using any routes.
            adb_generation = generation;
            hardware_ids.clear();
            bluetooth_routes.clear();
            app_states.clear();
            for route in &extra.camera_sync_routes {
                revoke_camera_sync_route(route, None);
            }
        }
        if lost_server {
            network_transports.clear();
            mirror_routes.clear();
            for route in std::iter::once(&extra.primary_speaker_route)
                .chain(extras.values().map(|session| &session.speaker_route))
            {
                route.send_if_modified(|current| replace_if_different(current, SpeakerRoute::Unspecified));
            }
            for control in extra.mirror_controls.values() {
                control.set_speaker_route(SpeakerRoute::Unspecified);
                control.clear_video_relay();
            }
            retry_forwarding.extend(current.iter().chain(extras.keys()).cloned());
            mirror_reconnect.forget_server().await;
        }
        if generation != before_listing {
            // This listing can have come from either side of the interruption.
            continue;
        }
        let AdbListing { ready: detected, denied_usb } = match devices {
            Some(listing) => listing,
            None if fake_tablets.is_some() => AdbListing::default(),
            None => {
                tokio::select! {
                    request = live_rates::accept(&rate_listener) => {
                        if let Some(socket) = request {
                            serve_live_control(socket, &extra, &settings_tx,
                                current.as_deref(), &serial_tx, &extras, &role_owners).await;
                        } else {
                            rate_listener = None;
                        }
                    }
                    _ = mirror_reconnect.wait_for_job() => {},
                    _ = adb_events.changed() => {},
                    _ = tokio::time::sleep(DEVICE_POLL) => {},
                }
                continue;
            }
        };
        mirror_reconnect.observe_usb_transports(&adb_transport, &detected, &discovery_hardware);
        let transport_ids: std::collections::HashMap<_, _> = detected.iter()
            .filter_map(|device| Some((device.serial.as_str(), device.transport_id?)))
            .collect();
        let mut devices: Vec<_> = detected.iter().map(|device| device.serial.clone()).collect();
        let attached = devices.clone();
        // Test hook: pretend a serial is attached so a second pipeline can be
        // exercised with one physical tablet and a loopback client.
        if let Some(fake) = fake_tablets {
            for f in fake.split(',').map(str::trim).filter(|f| !f.is_empty()) {
                if !devices.iter().any(|d| d == f) {
                    devices.push(f.to_string());
                }
            }
        }
        // An automatically opened but unconfirmed connection must never enter
        // normal device selection, even when its identity names another profile.
        let discovery_aliases = mirror_reconnect.filter_attached(&mut devices, &attached);
        network_transports.retain(|serial, _| devices.contains(serial));
        for serial in devices.iter().filter(|serial| is_network_serial(serial)) {
            if let Some(&id) = transport_ids.get(serial.as_str()) {
                if network_transports.insert(serial.clone(), id).is_some_and(|old| old != id) {
                    hardware_ids.remove(serial);
                    bluetooth_routes.remove(serial);
                    app_states.remove(serial);
                    if let Some((hardware, _)) = mirror_routes.remove(serial) {
                        if let Some(control) = extra.mirror_controls.get(&hardware) {
                            control.set_speaker_route(SpeakerRoute::Unspecified);
                        }
                    }
                    retry_forwarding.insert(serial.clone());
                }
            }
        }
        for alias in discovery_aliases.keys().filter(|alias| !transport_ids.contains_key(alias.as_str())) {
            hardware_ids.remove(alias);
        }
        let (selected, live_network) = select_devices(
            devices, &adb_transport, &mut hardware_ids, &mut bluetooth_routes,
            &extra.mirror_sources, &discovery_aliases,
        ).await;
        devices = selected;
        let camera_sync_candidate = |serial: &str| {
            if !managed_adb || is_fake_serial(serial) {
                return None;
            }
            // adbd can list a tablet's listeners across its transports.
            // A simultaneous PAN alias makes that read insufficient for the hint.
            if has_camera_pan_alias(serial, &hardware_ids, &bluetooth_routes) {
                return None;
            }
            let mut rows = detected.iter().filter(|device| device.serial == serial);
            let device = rows.next()?;
            if rows.next().is_some() {
                return None;
            }
            CameraSyncBinding::from_device(device, bluetooth_routes.get(serial), generation)
        };
        for (serial, slot) in current.iter().map(|serial| (serial, 0))
            .chain(extras.iter().map(|(serial, session)| (serial, session.instance)))
        {
            let candidate = (devices.contains(serial) && !retry_forwarding.contains(serial))
                .then(|| camera_sync_candidate(serial)).flatten();
            revoke_camera_sync_route(&extra.camera_sync_routes[slot as usize], candidate.as_ref());
        }
        app_states.retain(|serial, _| devices.contains(serial));
        let scan_started = Instant::now();
        let scan_due = scan_started.duration_since(last_app_scan) >= Duration::from_secs(10);
        let probe_targets: Vec<_> = devices
            .iter()
            .filter(|s| !is_fake_serial(s) && (scan_due || !app_states.contains_key(*s)))
            // Android hides the Activity while a screen we put to sleep is
            // off. Keep its assigned virtual output through that interval.
            .filter(|serial| !standby.keeps_session(hardware_id(serial, &hardware_ids)))
            .filter(|serial| {
                // A mirror already awaiting its own restart is eligible even
                // without an app-status result. Keep the extra shell round
                // trip out of the verified hardware's recovery path.
                !is_network_serial(serial) || !hardware_ids.get(*serial)
                    .and_then(|hardware| extra.mirror_controls.get(hardware))
                    .is_some_and(MirrorControl::restart_pending)
            })
            .collect();
        let has_probe_targets = !probe_targets.is_empty();
        let standby_can_interrupt = host_power.is_some()
            && (current.is_some() || !extras.is_empty() || !mirror_routes.is_empty()
                || role_owners.values().any(|owner| owner.active()));
        let probes = probe_targets.into_iter()
            .map(|serial| async move { (serial, app_available(serial, app_package, auto_launch).await) });
        let scan = futures_util::future::join_all(probes);
        let observations = if has_probe_targets {
            // Handle changes for assigned displays even during another
            // tablet's first probe. Devices awaiting a result are ineligible.
            let switch_waiting = || devices.iter().any(|serial| {
                let Some((owner, route)) = mirror_routes.get(serial) else { return false; };
                let transport_id = transport_ids.get(serial.as_str()).copied();
                if route.transport_id.is_none() || route.transport_id != transport_id
                    || hardware_id(serial, &hardware_ids) != owner
                    || !app_states.get(serial).copied().flatten().unwrap_or(true)
                {
                    return false;
                }
                extra.mirror_controls.get(owner).is_some_and(|control| {
                    !control.restart_pending() && control.video_switch.available()
                        && control.selection.lock().unwrap().is_some()
                })
            });
            let standby_activity = async {
                if !standby_can_interrupt {
                    std::future::pending::<()>().await;
                }
                if !standby_pending {
                    tokio::select! {
                        _ = display_standby::HostPower::changed(&mut host_power) => {},
                        _ = standby.wait_for_work() => {},
                    }
                    standby_pending = true;
                }
            };
            app_scan_or_live_change(&extra.mirror_wake, switch_waiting, standby_activity, scan, postponed_app_scan).await
        } else {
            Some(scan.await)
        };
        postponed_app_scan = observations.is_none();
        let refresh = scan_due && !postponed_app_scan;
        let scanned = (scan_due || has_probe_targets) && !postponed_app_scan;
        if refresh {
            last_app_scan = scan_started;
        }
        if postponed_app_scan {
            info!(elapsed_ms = scan_started.elapsed().as_millis() as u64,
                "Deferred tablet app scan for display standby or mirror selection");
        }
        for (serial, status) in observations.into_iter().flatten() {
            let previous = app_states.entry(serial.clone()).or_default();
            // A transient ADB failure is not evidence that the app is gone.
            if status.is_some() {
                *previous = status;
            }
        }
        if adb_events.generation() != generation {
            continue;
        }
        // A reused WLAN address belongs to the new peer. Do not select it,
        // clean its forwards, or interpret its app state on behalf of the old slot.
        // A known role alias must not fall through to legacy attach while
        // a renewed ADB endpoint has no verified hardware identity yet.
        let unverified_role_wlan = role_transports.iter().filter_map(|(hardware, transport)| {
            let alias = &transport.key.0;
            (transport.verified_wifi && hardware_ids.get(alias) != Some(hardware)).then_some(alias)
        });
        let foreign_wlan: HashSet<_> = wlan_owners.iter().filter(|(alias, owner)| {
            network_owner_changed(alias, owner, &hardware_ids)
        }).map(|(alias, _)| alias).chain(unverified_role_wlan).cloned().collect();
        devices.retain(|serial| !foreign_wlan.contains(serial));
        let role_config = (!role_owners.is_empty() || !revoked_roles.is_empty()).then(config::FileConfig::load);
        if let Some(cfg) = &role_config {
            let revoked: Vec<_> = role_owners.keys().filter(|hardware|
                !display_role::granted(cfg, hardware)).cloned().collect();
            for hardware in revoked {
                if let Some(owner) = role_owners.remove(&hardware) {
                    owner.withdraw().await;
                }
                role_transports.remove(&hardware);
                role_missing.remove(&hardware);
                if let Some(control) = extra.mirror_controls.get(&hardware) {
                    control.clear_video_relay();
                    control.set_codec(None);
                }
                if cfg.tablets.get(&hardware).and_then(|profile| profile.mirror_source.as_ref()).is_none() {
                    revoked_roles.insert(hardware);
                }
            }
        }
        let role_now = Instant::now();
        let role_devices: HashMap<_, _> = devices.iter().filter_map(|serial| {
            let hardware = hardware_id(serial, &hardware_ids);
            let late_wlan_return = role_transports.get(hardware).is_some_and(|transport| {
                transport.late_wlan_return(serial, role_missing.get(hardware), role_now)
            });
            (role_owners.contains_key(hardware) && !late_wlan_return)
                .then(|| (hardware.to_owned(), serial.clone()))
        }).collect();
        for (hardware, owner) in &mut role_owners {
            if role_devices.contains_key(hardware) {
                role_missing.remove(hardware);
            } else if owner.ingress().is_some() {
                let verified_wifi = role_transports.get(hardware).is_some_and(|transport| transport.verified_wifi);
                let since = *role_missing.entry(hardware.clone())
                    .or_insert(if verified_wifi { listing_started } else { role_now });
                if !within_transport_grace(role_now, since, verified_wifi) {
                    owner.detach().await;
                    role_transports.remove(hardware);
                    role_missing.remove(hardware);
                }
            }
        }
        mirror_reconnect.observe_selected(
            &devices, &hardware_ids, &bluetooth_routes, &extra.mirror_sources, live_network,
        );
        mirror_reconnect.start(&adb_transport, &discovery_hardware);
        let available_devices = devices;
        // The enrolled owner must be exclusive: normal attach/repair must
        // never change its pair or issue the shared direct credentials.
        let (mirrors, mut normal): (Vec<_>, Vec<_>) = available_devices.iter()
            .filter(|serial| !role_owners.contains_key(hardware_id(serial, &hardware_ids)))
            .cloned()
            .partition(|serial| {
                let hardware = hardware_id(serial, &hardware_ids);
                extra.mirror_sources.contains_key(hardware) && !revoked_roles.contains(hardware)
            });
        let now = Instant::now();
        filter_wlan_handoff_candidates(&mut normal, &wlan_owners, &hardware_ids, &missing_since, now);
        let primary_hardware = serial_tx.borrow().clone();
        let devices = eligible_tablets(normal, &app_states, |serial| {
            let hardware = hardware_id(serial, &hardware_ids);
            (current.as_deref() == Some(serial) && primary_hardware.as_deref() == Some(hardware))
                || extras.get(serial).is_some_and(|session| session.hardware == hardware)
        });
        let mut pending_attachments = Vec::new();
        let replacement = |old: &str, hardware: &str| {
            devices.iter().find(|serial| {
                serial.as_str() != old && hardware_id(serial, &hardware_ids) == hardware
            }).cloned()
        };
        let mut handoff_launch = |old: &str, new: &str| {
            if !auto_launch {
                return None;
            }
            if bluetooth_routes.get(old).is_some_and(bluetooth::AdbLink::is_pan)
                || bluetooth_routes.get(new).is_some_and(bluetooth::AdbLink::is_pan)
            {
                return attached.iter().any(|serial| serial == old).then_some(AppLaunch::Restart);
            }
            (token.is_some() && (transport_of(old) != transport_of(new)
                || (wlan_owners.contains_key(old) && is_network_serial(new)))).then(|| {
                let id = next_handoff_id;
                next_handoff_id += 1;
                AppLaunch::ReconnectTransport(id)
            })
        };
        if let Some((old, hardware)) = current.as_ref().zip(primary_hardware.as_deref()) {
            if let Some(serial) = replacement(old, hardware).filter(|serial| !extras.contains_key(serial)) {
                info!(%hardware, from = %old, to = %serial, "Changing ADB transport for tablet slot 1");
                announce_transport(&serial);
                if let Some(launch) = handoff_launch(old, &serial) {
                    handoff_launches.insert(serial.clone(), launch);
                }
                pending_attachments.push((serial.clone(), video_port, input_port, tablet_tx.clone()));
                current = Some(serial);
            }
        }
        // Rekey existing sessions before detach detection. Both ADB names
        // address the same device-side listeners, so never remove the old
        // reverse mappings after handing them to the new transport.
        let handoffs: Vec<_> = extras.iter().filter_map(|(old, session)| {
            replacement(old, &session.hardware)
                .filter(|serial| current.as_ref() != Some(serial) && !extras.contains_key(serial))
                .map(|serial| (old.clone(), serial))
        }).collect();
        for (old, serial) in handoffs {
            let session = extras.remove(&old).expect("handoff owns an existing slot");
            info!(hardware = %session.hardware, from = %old, to = %serial,
                "Changing ADB transport for tablet slot {}", session.instance + 1);
            if let Some(launch) = handoff_launch(&old, &serial) {
                handoff_launches.insert(serial.clone(), launch);
            }
            pending_attachments.push((
                serial.clone(), session.video_port, session.input_port, session.tablet_tx.clone(),
            ));
            extras.insert(serial, session);
        }

        // The same ADB address can now reach a different physical tablet.
        // Retire old slots locally, without removing forwards on the new peer.
        let changed_owner = |serial: &str, owner: &str| !foreign_wlan.contains(serial)
            && network_owner_changed(serial, owner, &hardware_ids);
        if let Some(serial) = current.as_deref().filter(|serial| {
            primary_hardware.as_deref().is_some_and(|owner| changed_owner(serial, owner))
        }) {
            info!(%serial, "ADB address now belongs to a different tablet");
            retry_forwarding.remove(serial);
            handoff_launches.remove(serial);
            current = None;
            extra.primary_speaker_route.send_if_modified(|route| replace_if_different(route, SpeakerRoute::Unspecified));
            let _ = serial_tx.send(None);
            let _ = tablet_tx.send(false);
        }
        let mut stopping = Vec::new();
        let replaced: Vec<_> = extras.iter().filter_map(|(serial, session)| {
            changed_owner(serial, &session.hardware).then(|| serial.clone())
        }).collect();
        for serial in replaced {
            let session = extras.remove(&serial).expect("replaced tablet owns an existing slot");
            info!(%serial, slot = session.instance + 1, "ADB address now belongs to a different tablet");
            retry_forwarding.remove(&serial);
            handoff_launches.remove(&serial);
            stopping.push(session.stop());
        }
        let can_modify_forwarding = |serial: &str| !is_network_serial(serial)
            || (hardware_ids.contains_key(serial) && !foreign_wlan.contains(serial));

        let usb_sysfs = Path::new("/sys/bus/usb/devices");
        // Even in USB-only mode a partial listing can precede the server-loss event.
        let usb_only_grace = managed_adb && adb_transport == "usb";
        missing_since.retain(|serial, _| current.as_ref() == Some(serial) || extras.contains_key(serial));
        for serial in current.iter().chain(extras.keys()) {
            if adb_transport != "auto" && !usb_only_grace && !wlan_owners.contains_key(serial) {
                continue;
            }
            if devices.contains(serial) {
                if missing_since.remove(serial).is_some() {
                    retry_forwarding.insert(serial.clone());
                }
            } else if (!foreign_wlan.contains(serial) && (extra.mirror_sources.contains_key(hardware_id(serial, &hardware_ids))
                || app_states.get(serial) == Some(&Some(false)))) || is_fake_serial(serial)
                || (usb_only_grace && (attached.contains(serial) || denied_usb.contains(serial)
                    || !usb_slots.remembered_usb_present(usb_sysfs, serial)))
            {
                missing_since.remove(serial);
            } else {
                missing_since.entry(serial.clone()).or_insert(if wlan_owners.contains_key(serial) { listing_started } else { now });
            }
        }
        usb_slots.retain_present(usb_sysfs, |serial| {
            (current.as_deref() == Some(serial) || extras.contains_key(serial))
                && !attached.iter().any(|attached| attached == serial)
                && !denied_usb.contains(serial)
                && app_states.get(serial) != Some(&Some(false))
        }, |serial| {
            if adb_transport == "auto" {
                // Give a newly unplugged tablet the normal transport handoff window.
                missing_since.insert(serial.to_owned(), now);
            }
        });
        let awaiting_transport = |serial: &str| {
            usb_slots.holds(serial)
                || missing_since.get(serial).is_some_and(|&since| within_transport_grace(now, since, wlan_owners.contains_key(serial)))
        };
        // Retry the full reverse pair if forwarding was interrupted halfway.
        // Merely listing existing ports cannot tell which transport owns them.
        for (serial, video, input, capture) in current.as_ref().map(|serial| {
            (serial, video_port, input_port, &tablet_tx)
        }).into_iter().chain(extras.iter().map(|(serial, session)| {
            (serial, session.video_port, session.input_port, &session.tablet_tx)
        })) {
            if retry_forwarding.contains(serial) && devices.contains(serial)
                && !pending_attachments.iter().any(|(pending, ..)| pending == serial)
            {
                pending_attachments.push((serial.clone(), video, input, capture.clone()));
            }
        }
        let preferred_slot = |serial: &str| {
            let id = hardware_ids.get(serial).map_or(serial, String::as_str);
            display_slots.get(id).copied().filter(|slot| *slot < extra.slot_count.max(1))
        };
        let mut found = pick_device(&devices, current.as_deref(), preferred_slot, |serial| {
            !extras.contains_key(serial)
        });
        if current.as_deref().is_some_and(awaiting_transport) {
            found = current.clone();
        }

        if let Some(old) = current.as_ref() {
            if found.as_ref() != Some(old)
                && attached.contains(old)
                && !(wlan_owners.contains_key(old) && !can_modify_forwarding(old))
                && (!can_modify_forwarding(old)
                    || !release_forwarding(old, transport_ids.get(old.as_str()).copied(), video_port, input_port).await)
            {
                found = current.clone();
            }
        }

        // Stop an extra first if it is about to become the primary. If its
        // transport is still up, keep the slot until its old ports are gone.
        let gone: Vec<_> = extras
            .keys()
            .filter(|s| (!devices.contains(*s) && !awaiting_transport(s)) || found.as_ref() == Some(*s))
            .cloned()
            .collect();
        for serial in gone {
            let session = &extras[&serial];
            if attached.contains(&serial)
                && (!can_modify_forwarding(&serial)
                    || !release_forwarding(&serial, transport_ids.get(serial.as_str()).copied(), session.video_port, session.input_port).await)
            {
                continue;
            }
            if let Some(session) = extras.remove(&serial) {
                info!("Tablet {} disconnected ({})", session.instance + 1, serial);
                stopping.push(session.stop());
            }
        }
        futures_util::future::join_all(stopping).await;
        if found.as_ref().is_some_and(|s| extras.contains_key(s)) {
            found = None;
        }

        match (&current, &found) {
            // Newly attached, or a different tablet than before.
            (None, Some(serial)) => {
                info!(
                    "Tablet connected over {} ({})",
                    transport_of(serial).label(),
                    serial
                );
                announce_transport(serial);
                let hardware = hardware_id(serial, &hardware_ids);
                let _ = serial_tx.send(Some(hardware.to_owned()));
                apply_tablet_profile(serial, hardware, &settings_tx, &extra.cli_rates);
                pending_attachments.push((serial.clone(), video_port, input_port, tablet_tx.clone()));
                current = found.clone();
                relaunches = 0;
                relaunch_backoff.delay = RELAUNCH_WAIT;
            }
            (Some(old), Some(serial)) if old != serial => {
                info!("Different tablet connected ({} → {})", old, serial);
                announce_transport(serial);
                let hardware = hardware_id(serial, &hardware_ids);
                // An alias switch keeps the existing display settings,
                // including a tablet request still queued for persistence.
                if serial_tx.borrow().as_deref() != Some(hardware) {
                    let _ = serial_tx.send(Some(hardware.to_owned()));
                    apply_tablet_profile(serial, hardware, &settings_tx, &extra.cli_rates);
                }
                pending_attachments.push((serial.clone(), video_port, input_port, tablet_tx.clone()));
                current = found.clone();
                relaunches = 0;
                relaunch_backoff.delay = RELAUNCH_WAIT;
            }
            (Some(old), None) => {
                info!("Tablet disconnected ({})", old);
                extra.primary_speaker_route.send_if_modified(|route| replace_if_different(route, SpeakerRoute::Unspecified));
                let _ = serial_tx.send(None);
                let _ = tablet_tx.send(false);
                current = None;
            }
            _ => {}
        }

        // Further tablets. Anything beyond the first that has a free slot.
        if extra.slot_count > 1 {
            for serial in devices.iter().filter(|s| current.as_ref() != Some(*s)).cloned() {
                if extras.contains_key(&serial) {
                    continue;
                }
                let used = |slot| extras.values().any(|s| s.instance == slot)
                    || role_owners.iter().any(|(hardware, owner)| {
                        owner.extended().is_some_and(|session| session.instance == slot)
                            || (role_devices.contains_key(hardware) && owner.committed().ok()
                                == Some((display_role::Role::Extended, Some(slot))))
                    });
                let Some(instance) = extra_display_slot(
                    extra.slot_count, preferred_slot(&serial), used,
                    |slot| devices.iter().any(|device| preferred_slot(device) == Some(slot)),
                ) else {
                    warn!("Tablet {} attached but all {} slots are taken", serial, extra.slot_count);
                    continue;
                };
                info!("Tablet {} connected over {} ({})", instance + 1, transport_of(&serial).label(), serial);
                let hardware = hardware_id(&serial, &hardware_ids);
                let Some(sess) = spawn_extra_session(&extra, instance, hardware, None) else {
                    continue;
                };
                apply_tablet_profile(&serial, hardware, &sess.settings_tx, &extra.cli_rates);
                save_extra_settings(&sess, &extra.cli_rates);
                pending_attachments.push((
                    serial.clone(), sess.video_port, sess.input_port, sess.tablet_tx.clone(),
                ));
                extras.insert(serial, sess);
            }
        }

        wlan_owners.retain(|serial, _| current.as_ref() == Some(serial) || extras.contains_key(serial));
        for serial in current.iter().chain(extras.keys()).filter(|s| devices.contains(*s)) {
            if let Some(owner) = hardware_ids.get(serial) {
                if is_verified_wlan_alias(serial, bluetooth_routes.get(serial)) {
                    wlan_owners.insert(serial.clone(), owner.clone());
                } else {
                    wlan_owners.remove(serial);
                }
            }
        }
        if managed_adb {
            usb_slots.record_listing(&detected, current.iter().chain(extras.keys())
                .filter(|&serial| !denied_usb.contains(serial) && app_states.get(serial) != Some(&Some(false)))
                .map(String::as_str));
        }
        // Publish the complete assignment before enabling any new output.
        let mut slots: Vec<_> = current.iter().map(|_| 0)
            .chain(extras.values().map(|session| session.instance))
            .chain(role_owners.values().filter_map(|owner| owner.extended().map(|session| session.instance))).collect();
        slots.sort_unstable();
        extra.assigned_tablets.send_if_modified(|previous| {
            if *previous == slots {
                return false;
            }
            *previous = slots;
            true
        });

        for (_, pending_video, _, _) in &pending_attachments {
            let slot = usize::from((pending_video - video_port) / 2);
            revoke_camera_sync_route(&extra.camera_sync_routes[slot], None);
        }

        // The device-side ports are per tablet. Keep the newly assigned slots
        // independent while adb prepares their forwarding and app sessions.
        for (_, _, _, capture) in pending_attachments.iter().filter(|(serial, ..)| is_fake_serial(serial)) {
            let _ = capture.send(true);
        }
        let physical_attachments = pending_attachments.iter().filter(|(serial, ..)| !is_fake_serial(serial));
        let default_launch = if auto_launch { AppLaunch::Resume } else { AppLaunch::None };
        let direct_speaker_route = |serial: &str| {
            speaker_route_for(serial, bluetooth_routes.get(serial), local_adb, transport_ids.get(serial).copied())
        };
        let results = futures_util::future::join_all(physical_attachments.clone().map(|(serial, video, input, capture)| {
            let launch = if standby.keeps_session(hardware_id(serial, &hardware_ids)) {
                AppLaunch::None
            } else {
                handoff_launches.get(serial).copied().unwrap_or(default_launch)
            };
            let slot = usize::from((video - video_port) / 2);
            let (owner, speaker_route) = if slot == 0 {
                (current.as_ref(), Some(&extra.primary_speaker_route))
            } else {
                let session = extras.get(serial).filter(|session| session.instance as usize == slot);
                (session.map(|_| serial), session.map(|session| &session.speaker_route))
            };
            let owns_forward = owner == Some(serial) && devices.contains(serial)
                && pending_attachments.iter().filter(|(_, pending_port, ..)| pending_port == video).count() == 1;
            let camera_sync = owns_forward
                .then(|| camera_sync_candidate(serial)).flatten()
                .map(|binding| (&extra.camera_sync_routes[slot], CameraSyncRoute { binding, tracked: tracked_adb.clone() }));
            let speaker = speaker_route.filter(|_| owns_forward && can_modify_forwarding(serial))
                .map(|route_tx| (route_tx, direct_speaker_route(serial)));
            on_tablet_connected(serial, *video, *input, capture, launch, token.as_deref(),
                extra.media_token.as_deref(), app_package, camera_sync, speaker)
        })).await;
        for ((serial, ..), forwarded) in physical_attachments.clone().zip(results) {
            if forwarded {
                retry_forwarding.remove(serial);
                handoff_launches.remove(serial);
            } else {
                retry_forwarding.insert(serial.clone());
            }
        }
        retry_forwarding.retain(|serial| current.as_ref() == Some(serial) || extras.contains_key(serial));
        handoff_launches.retain(|serial, _| retry_forwarding.contains(serial));

        // A resumed daemon can inherit forwards that do not need rebinding.
        // Publish the policy once their existing owners and transport are visible.
        for (serial, route_tx) in current.iter().map(|serial| (serial, &extra.primary_speaker_route))
            .chain(extras.iter().map(|(serial, session)| (serial, &session.speaker_route)))
        {
            if devices.contains(serial) && !retry_forwarding.contains(serial) && can_modify_forwarding(serial) {
                route_tx.send_if_modified(|route| replace_if_different(route, direct_speaker_route(serial)));
            }
        }

        let camera_sync_proofs: Vec<_> = extra.camera_sync_routes.iter().enumerate().filter_map(|(slot, route)| {
            let owner = if slot == 0 {
                current.as_ref().map(|serial| (serial, video_port, input_port))
            } else {
                extras.iter().find_map(|(serial, session)| (session.instance as usize == slot)
                    .then_some((serial, session.video_port, session.input_port)))
            };
            let candidate = owner.filter(|(serial, video, _)| devices.contains(serial)
                && !retry_forwarding.contains(*serial)
                && pending_attachments.iter().filter(|(_, pending_video, ..)| pending_video == video).count() <= 1)
                .and_then(|(serial, video, input)| Some((camera_sync_candidate(serial)?, video, input)));
            revoke_camera_sync_route(route, candidate.as_ref().map(|(binding, ..)| binding));
            let (binding, video, input) = candidate.filter(|_| camera_sync_needs_background_proof(&adb_transport, route))?;
            let candidate = CameraSyncRoute { binding, tracked: tracked_adb.clone() };
            Some(candidate.confirm(route, video, input))
        }).collect();

        let mut learned_slots = Vec::new();
        for (serial, video, _, _) in physical_attachments {
            let id = hardware_ids.get(serial).unwrap_or(serial);
            let slot = u32::from((video - video_port) / 2);
            if !display_slots.contains_key(id) && !display_slots.values().any(|&assigned| assigned == slot) {
                display_slots.insert(id.clone(), slot);
                discovery_hardware.insert(id.clone());
                learned_slots.push((id.clone(), slot));
            }
        }
        if !learned_slots.is_empty() {
            if let Err(error) = config::FileConfig::update_async(move |cfg| {
                for (id, slot) in learned_slots {
                    if cfg.tablets.values().any(|profile| profile.display_slot == Some(slot)) {
                        continue;
                    }
                    cfg.tablets.entry(id).or_default().display_slot.get_or_insert(slot);
                }
            }).await {
                warn!("Failed to persist tablet display slots: {error:#}");
            }
        }

        if !extra.mirror_controls.is_empty() {
            use config::MirrorSourceId;
            mirror_routes.retain(|serial, _| mirrors.contains(serial)
                || attached.contains(serial) && is_network_serial(serial) && !hardware_ids.contains_key(serial));
            for (hardware, control) in &extra.mirror_controls {
                if role_owners.contains_key(hardware) { continue; }
                if !mirror_routes.values().any(|(active, _)| active == hardware) {
                    control.set_speaker_route(SpeakerRoute::Unspecified);
                    control.clear_video_relay();
                    control.set_codec(None);
                }
            }
            let (can_preview, can_capture_desktop) = *preview_available.borrow_and_update();
            if can_capture_desktop {
                desktop_mirrors.refresh(&extra.mirrors, extra.mirror_controls.len(), refresh).await;
            }
            let display_mode = !*extra.mode_tx.borrow();
            let primary_hardware = serial_tx.borrow().clone();
            let mut sources: Vec<_> = primary_hardware.map(|hardware| (MirrorSourceId::Tablet(hardware), 1))
                .into_iter().chain(extras.values().map(|session| {
                    (MirrorSourceId::Tablet(session.hardware.clone()), mirror_monitor_number(video_port, session.video_port))
                })).chain(role_owners.values().filter_map(|owner| owner.extended().map(|session| {
                    (MirrorSourceId::Tablet(session.hardware.clone()), mirror_monitor_number(video_port, session.video_port))
                }))).filter(|_| display_mode).collect();
            sources.extend(desktop_mirrors.active.iter().map(|(name, mirror)| {
                (MirrorSourceId::X11Output(name.clone()), mirror.number)
            }));
            sources.sort_unstable_by_key(|(_, number)| *number);
            let sources: std::sync::Arc<[_]> = sources.into();
            let mut mirror_devices: Vec<_> = mirrors.iter().collect();
            mirror_devices.sort_unstable_by(|a, b| hardware_id(a, &hardware_ids).cmp(hardware_id(b, &hardware_ids)));
            for (hardware, control) in &extra.mirror_controls {
                if role_owners.contains_key(hardware) { continue; }
                if !mirror_devices.iter().any(|serial| hardware_id(serial, &hardware_ids) == hardware) {
                    control.target.send_if_modified(|target| target.take().is_some());
                    control.monitors.send_if_modified(|state| state.update(sources.clone(), None));
                }
            }
            let reconnect_state = &mirror_reconnect.shared;
            let device_events = &adb_events;
            let reconciles: Vec<_> = mirror_devices.into_iter().map(|serial| {
                let hardware = hardware_id(serial, &hardware_ids);
                let preferred = &extra.mirror_sources[hardware];
                let control = &extra.mirror_controls[hardware];
                let selected = mirror_selections.entry(hardware.to_owned()).or_default();
                let previous = mirror_routes.get(serial)
                    .filter(|(owner, _)| owner == hardware)
                    .map(|(_, route)| *route);
                let app_available = app_states.get(serial).copied().flatten().unwrap_or(previous.is_some());
                let chosen = control.can_route(app_available)
                    .then(|| {
                        let command = control.selection.lock().unwrap().take();
                        let before = command.as_ref().map(|_| selected.clone());
                        let active = control.monitors.borrow();
                        let chosen = select_mirror_source(preferred, &sources, selected,
                            active.active_source(), command);
                        if before.is_some_and(|old| old != *selected) {
                            if let Some(choice) = selected.clone() {
                                pending_mirror_selections.insert(hardware.to_owned(), choice);
                            }
                        }
                        chosen
                    }).flatten();
                let link = bluetooth_routes.get(serial);
                let transport_id = transport_ids.get(serial.as_str()).copied();
                let speaker_route = speaker_route_for(serial, link, local_adb, transport_id);
                let on_pan = speaker_route.is_pan();
                let high_quality_link = preview_link_has_headroom(serial, link, local_adb);
                let use_preview = can_preview && (on_pan || control.prefer_preview);
                let source = chosen.and_then(|(source, number)| {
                    if let MirrorSourceId::X11Output(output) = source {
                        return desktop_mirrors.active.get(output).map(|desktop| MirrorSource {
                            name: output,
                            video_port: desktop.port(use_preview),
                            target: Some(input::MirrorTarget::X11Output(output.clone())),
                            on_demand: true,
                            codec: capture::Codec::H264,
                        });
                    }
                    let full_port = video_port + (number - 1) * 2;
                    let (preview, card, settings) = if full_port == video_port {
                        (extra.preview_video_port, *extra.primary_card.borrow(), &settings_tx)
                    } else {
                        let session = extras.values().chain(role_owners.values().filter_map(|owner| owner.extended()))
                            .find(|session| session.video_port == full_port)?;
                        (session.preview_video_port, *session.card.borrow(), &session.settings_tx)
                    };
                    let preview = preview.filter(|_| use_preview)
                        .map(|ports| ports.for_transport(high_quality_link));
                    let codec = if preview.is_some() {
                        capture::Codec::H264
                    } else {
                        settings.borrow().codec()
                    };
                    Some(MirrorSource {
                        name: source.name(),
                        video_port: preview.unwrap_or(full_port),
                        target: card.map(input::MirrorTarget::Card),
                        on_demand: preview.is_some(),
                        codec,
                    })
                });
                let requested = source.as_ref().map(|source| control.route(source, transport_id, on_pan));
                let available = sources.clone();
                async move {
                    let mut fallback = (is_network_serial(serial) && !on_pan && previous.is_none()).then_some(WlanFallback {
                        reconnect_state, device_events, generation, hardware, serial, listing_started, deferred: false,
                    });
                    let (route, app_started) = reconcile_mirror(serial, transport_id,
                        source, control, previous, refresh, auto_launch, app_package, speaker_route,
                        fallback.as_mut(),
                    ).await;
                    if route.is_none() {
                        control.set_speaker_route(SpeakerRoute::Unspecified);
                        control.clear_video_relay();
                        control.set_codec(None);
                    }
                    control.monitors.send_if_modified(|state| {
                        let displayed = if route == requested {
                            route.and(chosen)
                        } else if route.is_some() && requested.is_some() {
                            // The route probe failed before any forwarding
                            // changes. Keep cycling from the display still shown.
                            state.active_source().and_then(|id| available.iter().find(|(source, _)| source == id))
                        } else {
                            None
                        };
                        state.update(available.clone(), displayed)
                    });
                    (serial, hardware, route, app_started, fallback.is_some_and(|fallback| fallback.deferred))
                }
            }).collect();
            let updates = pending_mirror_selections.clone();
            let save_selections = async move {
                if updates.is_empty() {
                    return Ok(false);
                }
                config::FileConfig::update_async(move |cfg| {
                    for (id, source) in updates {
                        if let Some(profile) = cfg.tablets.get_mut(&id).filter(|profile| profile.mirror_source.is_some()) {
                            profile.mirror_selection = Some(source);
                        }
                    }
                }).await
            };
            // Each mirror belongs to a different physical device. A timeout
            // on the slow Bluetooth link must not delay the Wi-Fi mirror.
            let (results, saved) = tokio::join!(futures_util::future::join_all(reconciles), save_selections);
            if let Err(error) = saved {
                warn!("Could not remember the requested tablet mirror source: {error:#}");
            } else {
                pending_mirror_selections.clear();
            }
            let mut list_again = false;
            for (serial, hardware, route, app_started, deferred) in results {
                if deferred {
                    info!(%serial, %hardware, "Rechecking mirror devices before starting WLAN fallback");
                    list_again = true;
                }
                if app_started {
                    // Our successful restart supersedes a visibility check
                    // taken while the app was stopped for repair.
                    app_states.insert(serial.clone(), Some(true));
                }
                if let Some(route) = route {
                    mirror_routes.insert(serial.clone(), (hardware.to_owned(), route));
                } else {
                    mirror_routes.remove(serial);
                }
            }
            if let Some(cfg) = role_config.as_ref() {
                // Snapshot peer routes before mutating one enrolled owner.
                // Relay changes, unlike ADB aliases, retain the native slot.
                let peers: HashMap<_, _> = extras.values().chain(role_owners.values().filter_map(|owner| owner.extended()))
                    .map(|session| (session.video_port, (session.preview_video_port, session.card.clone(), session.settings_tx.clone())))
                    .collect();
                let occupied: HashSet<_> = peers.keys().map(|port| u32::from((*port - video_port) / 2)).collect();
                let reserved: HashMap<_, _> = role_owners.iter().filter_map(|(hardware, runtime)| {
                    let (_, slot) = runtime.committed().ok()?;
                    Some((slot?, hardware.clone()))
                }).collect();
                for (hardware, alias) in &role_devices {
                    let Some(owner) = role_owners.get_mut(hardware) else { continue };
                    let Some(device) = detected.iter().find(|device| device.serial == *alias) else { continue };
                    let Some(id) = device.transport_id else { continue };
                    let Some(selected) = display_role::Owner::from_profile(cfg, hardware, device, generation) else { continue };
                    let Some(control) = extra.mirror_controls.get(hardware) else { continue };
                    let Some(video_relay) = control.video_relay.as_ref() else { continue };
                    let Ok((role, recorded_slot)) = owner.committed() else { continue };
                    let key = (alias.clone(), generation, id);
                    let has_ingress = owner.ingress().is_some()
                        && role_transports.get(hardware).is_some_and(|transport| transport.key == key);
                    let preferred = &extra.mirror_sources[hardware];
                    let own_source = MirrorSourceId::Tablet(hardware.clone());
                    let available: Arc<[_]> = sources.iter().filter(|(source, _)| source != &own_source)
                        .cloned().collect::<Vec<_>>().into();
                    let selected_source = mirror_selections.entry(hardware.clone()).or_default();
                    let command = control.selection.lock().unwrap().take();
                    let last = control.monitors.borrow().active_source().cloned();
                    let mut selection = selected_source.clone();
                    let chosen = select_mirror_source(preferred, &available, &mut selection, last.as_ref(), command);
                    let link = bluetooth_routes.get(alias);
                    let speaker_route = speaker_route_for(alias, link, local_adb, Some(id));
                    let use_preview = can_preview && (speaker_route.is_pan() || control.prefer_preview);
                    let mut source = chosen.and_then(|(source, number)| {
                        if let MirrorSourceId::X11Output(output) = source {
                            return desktop_mirrors.active.get(output).map(|desktop| (
                                desktop.port(use_preview), capture::Codec::H264, Some(input::MirrorTarget::X11Output(output.clone())),
                            ));
                        }
                        let full_port = video_port + (number - 1) * 2;
                        let (preview, card, settings) = if full_port == video_port {
                            (extra.preview_video_port, &extra.primary_card, &settings_tx)
                        } else {
                            let (preview, card, settings) = peers.get(&full_port)?;
                            (*preview, card, settings)
                        };
                        let preview = preview.filter(|_| use_preview)
                            .map(|ports| ports.for_transport(preview_link_has_headroom(alias, link, local_adb)));
                        let codec = if preview.is_some() { capture::Codec::H264 } else { settings.borrow().codec() };
                        let card = (*card.borrow())?;
                        Some((preview.unwrap_or(full_port), codec, Some(input::MirrorTarget::Card(card))))
                    });
                    if let Some((port, codec, _)) = source.as_ref() {
                        let previous = video_relay.selected_port();
                        let prior_codec = *control.codec.borrow();
                        if previous != Some(*port) || prior_codec != Some(*codec) {
                            video_relay.select(*port);
                            control.set_codec(Some(*codec));
                            if role == display_role::Role::Mirror && has_ingress
                                && previous.is_some() && !control.video_switch.restart(Duration::from_secs(5)).await
                            {
                                video_relay.select(previous.unwrap());
                                control.set_codec(prior_codec);
                                source = None;
                            }
                        }
                    }
                    if let Some((port, codec, target)) = source.as_ref() {
                        let route = MirrorRoute { video_port: *port, forward_port: video_relay.port, transport_id: Some(id), codec: *codec };
                        control.finish_warm_switch(route, speaker_route, target.clone());
                        if role == display_role::Role::Mirror {
                            control.monitors.send_if_modified(|state| state.update(available.clone(), chosen));
                        }
                        if selection != *selected_source {
                            if let Some(choice) = &selection {
                                pending_mirror_selections.insert(hardware.clone(), choice.clone());
                            }
                            *selected_source = selection;
                        }
                    }
                    let used = |slot| occupied.contains(&slot)
                        || reserved.get(&slot).is_some_and(|assigned| assigned != hardware);
                    let free_slot = match role {
                        display_role::Role::Extended => recorded_slot.filter(|&slot| {
                            owner.extended().is_some_and(|session| session.instance == slot)
                                || (!used(slot) && display_role::permits_slot(cfg, hardware, slot))
                        }),
                        display_role::Role::Mirror => free_role_slot(cfg, hardware, extra.slot_count,
                            display_slots.get(hardware).copied(), used),
                    };
                    if owner.ingress().is_none() {
                        if !auto_launch && app_states.get(alias) != Some(&Some(true)) { continue; }
                        if role == display_role::Role::Mirror && source.is_none() { continue; }
                        if role == display_role::Role::Extended && free_slot.is_none() { continue; }
                    }
                    let (_selected, selected) = watch::channel(Some(selected));
                    let verify = |goal| {
                        anyhow::ensure!(!*extra.shutdown_rx.borrow() && !*extra.mode_tx.borrow(), "The role outputs are stopping");
                        if goal == display_role::Role::Mirror {
                            anyhow::ensure!(source.as_ref().is_some_and(|(port, _, _)| video_relay.is_selected(*port)),
                                "The role mirror destination is no longer available");
                        }
                        Ok(())
                    };
                    let tick = display_role::runtime_role::RouteTick {
                        template: &extra, mirror: control, selected, tracked: tracked_adb.clone(), alias,
                        free_slot, mirror_target: source.as_ref().and(control.role_targets.as_ref()),
                        verify_destination: &verify,
                    };
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(14);
                    let prior_slot = owner.extended().map(|session| session.instance);
                    let result = if !has_ingress {
                        let handoff = next_handoff_id;
                        next_handoff_id += 1;
                        let result = owner.reopen(&tick, handoff, deadline).await;
                        if result.is_ok() {
                            let verified_wifi = hardware_ids.get(alias) == Some(hardware)
                                && is_verified_wlan_alias(alias, link);
                            role_transports.insert(hardware.clone(), ConfirmedRoleTransport { key, verified_wifi });
                        }
                        result
                    } else {
                        owner.step(tick, deadline).await
                    };
                    if let Err(error) = result {
                        tracing::debug!(%hardware, "Display role owner has no publishable route: {error:#}");
                    } else if let Ok((next_role, _)) = owner.committed() {
                        let new_slot = owner.extended().map(|session| session.instance);
                        if prior_slot != new_slot {
                            extra.assigned_tablets.send_modify(|slots| {
                                if let Some(old) = prior_slot { slots.retain(|&slot| slot != old); }
                                if let Some(slot) = new_slot { if !slots.contains(&slot) { slots.push(slot); slots.sort_unstable(); } }
                            });
                        }
                        if next_role != role || prior_slot != new_slot {
                            if let Some(slot) = new_slot { display_slots.insert(hardware.clone(), slot); }
                            // Rebuild peer/source/slot snapshots before the next request.
                            list_again = true;
                            break;
                        }
                    }
                }
            }
            if list_again {
                continue;
            }
        }

        if let Some(host_power) = host_power.as_ref().filter(|power| standby.wants_routes(power)) {
            let display_mode = !*extra.mode_tx.borrow();
            standby.reconcile(host_power, app_package, available_devices.iter()
                .filter(|serial| !is_fake_serial(serial) && can_modify_forwarding(serial))
                .map(|serial| {
                    let hardware = hardware_id(serial, &hardware_ids);
                    let mirror = |hardware| extra.mirror_controls.get(hardware)
                        .map(|control| &control.device_slot);
                    let slot = if let Some(owner) = role_owners.get(hardware).filter(|owner| owner.active()) {
                        match owner.extended() {
                            Some(session) if display_mode => extra.input_slots.get(session.instance as usize),
                            Some(_) => None,
                            None => mirror(hardware),
                        }
                    } else if mirror_routes.contains_key(serial) {
                        mirror(hardware)
                    } else if !display_mode {
                        None
                    } else if current.as_ref() == Some(serial) {
                        extra.input_slots.first()
                    } else {
                        extras.get(serial).and_then(|session| extra.input_slots.get(session.instance as usize))
                    };
                    display_standby::Route {
                        serial,
                        hardware,
                        transport_id: transport_ids.get(serial.as_str()).copied(),
                        consent: slot.and_then(input::InputDeviceSlot::display_standby_consent),
                    }
                }));
        }
        standby_pending = false;

        // A restart can assign a different tablet to a slot while ADB still
        // forwards the previous tablet to it. Inspect only canonical devices:
        // both transports of one tablet can share the same reverse listeners.
        if scanned {
            let unassigned = available_devices.iter().filter(|serial| {
                can_modify_forwarding(serial) && current.as_ref() != Some(*serial)
                    && !extras.contains_key(*serial)
                    && !extra.mirror_sources.contains_key(hardware_id(serial, &hardware_ids))
                    && !is_fake_serial(serial)
            });
            futures_util::future::join_all(unassigned.map(|serial| {
                release_stale_forwarding(serial, transport_ids.get(serial.as_str()).copied(),
                    video_port, input_port, extra.slot_count.max(1))
            })).await;
        }

        if postponed_app_scan {
            // Run one full maintenance pass before deferring another app scan.
            continue;
        }

        // Retain the periodic repair checks even when ADB events wake this
        // loop between polls. Also wake at once if a client turned up
        // without the token: the app was started by hand, and launching it
        // again over adb is how it gets one. Rate-limited so a misbehaving
        // client cannot make us hammer adb.
        let extra_relaunch = async {
            if extras.is_empty() {
                return std::future::pending::<String>().await;
            }
            let requests = extras.iter_mut().map(|(serial, session)| Box::pin(async move {
                session.relaunch_backoff.wait_for_request(&mut session.relaunch_rx).await;
                serial.clone()
            }));
            futures_util::future::select_all(requests).await.0
        };
        let desktop_changed = async {
            let encoder_probe_completed = async {
                if preview_available.changed().await.is_err() {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                _ = desktop_mirrors.wait_for_change() => {},
                _ = encoder_probe_completed => {},
            }
        };
        tokio::select! {
            request = live_rates::accept(&rate_listener) => {
                if let Some(socket) = request {
                    serve_live_control(socket, &extra, &settings_tx,
                        current.as_deref(), &serial_tx, &extras, &role_owners).await;
                } else {
                    rate_listener = None;
                }
            }
            _ = mirror_reconnect.wait_for_job() => {},
            _ = adb_events.changed() => {},
            _ = extra.mirror_wake.notified() => {},
            _ = display_standby::HostPower::changed(&mut host_power) => {
                standby_pending = true;
            },
            _ = standby.wait_for_work() => {
                standby_pending = true;
            },
            _ = desktop_changed => {},
            _ = async {
                // A slow optional read never holds up a handoff, launch or repair.
                futures_util::future::join_all(camera_sync_proofs).await;
                std::future::pending::<()>().await;
            } => {},
            _ = async {
                if managed_adb {
                    device_poll.tick().await;
                } else {
                    tokio::time::sleep(DEVICE_POLL).await;
                }
            } => {
                polls_since_check += 1;
                if polls_since_check < APP_CHECK_EVERY {
                    continue;
                }
                polls_since_check = 0;
                // Nothing attached, but this tablet has been set up for
                // Wi-Fi: try to get it back. adb answers instantly when the
                // tablet is not reachable, so this costs nothing while it is
                // off or out of range.
                if current.is_none() && !wifi_address.is_empty() && adb_transport != "usb" {
                    let out = adb_server::command()
                        .args(["connect", &wifi_address])
                        .output()
                        .await;
                    if let Ok(o) = out {
                        let said = String::from_utf8_lossy(&o.stdout);
                        if said.contains("connected") && !wifi_announced {
                            info!("Reconnected to the tablet over Wi-Fi ({})", wifi_address);
                            wifi_announced = true;
                        }
                    }
                }
                // An adb server that was killed or restarted (an IDE closing
                // it, `adb kill-server`) takes the port forwards with it while
                // the tablet stays attached, so nothing above notices. Put
                // them back; the app keeps retrying and reconnects by itself.
                let routes: Vec<_> = extras.iter()
                    .map(|(serial, sess)| (serial.as_str(), sess.video_port, sess.input_port))
                    .chain(current.as_deref().map(|serial| (serial, video_port, input_port)))
                    .filter(|(serial, _, _)| devices.iter().any(|d| d == serial) && !is_fake_serial(serial))
                    .collect();
                let repairs = routes.iter().map(|&(serial, video, input)| {
                    restore_forwarding(serial, transport_ids.get(serial).copied(), video, input)
                });
                futures_util::future::join_all(repairs).await;
                let Some(serial) = current.as_deref() else { continue };
                if !devices.iter().any(|device| device == serial) {
                    continue;
                }
                if !auto_launch || is_fake_serial(serial) || standby.keeps_session(hardware_id(serial, &hardware_ids)) {
                    continue;
                }
                match app_running(serial, app_package).await {
                    Some(true) if relaunch_backoff.ready_at(Instant::now()) => {
                        // Keep the cooldown when a launch has not stayed up
                        // long enough to make another attempt eligible.
                        relaunch_backoff.delay = RELAUNCH_WAIT;
                    }
                    Some(false) if relaunch_backoff.ready_at(Instant::now()) => {
                        let delay = relaunch_backoff.record_attempt(Instant::now());
                        info!(
                            "The app is not running on the tablet — launching it again (next try in {:?} if it does not stay up)",
                            delay
                        );
                        deliver_app_session(serial, token.as_deref(), extra.media_token.as_deref(), None, app_package, AppLaunch::Resume, None).await;
                    }
                    _ => {}
                }
            }
            _ = relaunch_backoff.wait_for_request(&mut relaunch_rx) => {
                if let Some(serial) = current.as_deref() {
                    if devices.iter().any(|device| device == serial)
                        && !is_fake_serial(serial)
                        && !standby.keeps_session(hardware_id(serial, &hardware_ids))
                        && (auto_launch || app_visible(serial, app_package).await == Some(true))
                    {
                        let delay = relaunch_backoff.record_attempt(Instant::now());
                        relaunches += 1;
                        if relaunches == 3 {
                            warn!(
                                "A client keeps connecting without a valid token. Update the \
                                 UScreen app on the tablet (1.1.0 or newer); the token will be \
                                 delivered again, less and less often, until it works."
                            );
                        }
                        info!("Delivering the session token to the app (attempt {}, next in {:?})", relaunches, delay);
                        deliver_app_session(serial, token.as_deref(), extra.media_token.as_deref(), None, app_package, AppLaunch::Resume, None).await;
                    }
                }
            }
            serial = extra_relaunch => {
                if devices.contains(&serial) && !is_fake_serial(&serial)
                    && !standby.keeps_session(hardware_id(&serial, &hardware_ids))
                    && (auto_launch || app_visible(&serial, app_package).await == Some(true))
                {
                    if let Some(session) = extras.get_mut(&serial) {
                        let delay = session.relaunch_backoff.record_attempt(Instant::now());
                        info!(%serial, ?delay, "Redelivering the session token to a tablet");
                        deliver_app_session(&serial, token.as_deref(), extra.media_token.as_deref(), None, app_package, AppLaunch::Resume, None).await;
                    }
                }
            }
        }
    }
}

/// Switch the tablet's adb to TCP and remember where it lives, so the daemon
/// can pick it up over Wi-Fi on its own from then on.
///
/// This is deliberately the adb route rather than a port of our own. The
/// video and input ports stay on loopback, reachable only through the tunnel
/// adb builds, so nothing new is exposed to the network and the tablet still
/// has to be a device this computer is authorised to talk to.
async fn setup_wifi(off: bool) -> Result<()> {
    if off {
        let address = config::FileConfig::load().wifi_address;
        if !address.is_empty() {
            let _ = adb_server::command()
                .args(["disconnect", &address])
                .output()
                .await;
        }
        config::FileConfig::update(|cfg| {
            if cfg.wifi_address == address {
                cfg.wifi_address.clear();
            }
        })?;
        println!("Wi-Fi off. Plug the cable in to use the tablet again.");
        return Ok(());
    }

    let Some(serial) = adb_devices(None).await.unwrap_or_default().ready
        .into_iter().map(|device| device.serial).find(|s| transport_of(s) == Transport::Usb)
    else {
        anyhow::bail!(
            "No tablet on USB. Plug the cable in for this one step — the tablet has to be told \
             to listen on the network, and only the cable can tell it."
        );
    };

    println!("Switching {} to Wi-Fi…", serial);
    let out = adb_server::command()
        .args(["-s", &serial, "tcpip", "5555"])
        .output()
        .await?;
    if !out.status.success() {
        anyhow::bail!("adb tcpip failed: {}", String::from_utf8_lossy(&out.stderr).trim());
    }
    // adbd restarts, taking the USB connection with it for a moment.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    let Some(ip) = tablet_ip(&serial).await else {
        anyhow::bail!(
            "The tablet is listening, but its address could not be read. Find it under \
             Settings → About tablet → Status, then put `wifi_address = \"<ip>:5555\"` in \
             ~/.config/uscreen/config.toml."
        );
    };
    let address = format!("{}:5555", ip);

    let out = adb_server::command().args(["connect", &address]).output().await?;
    let said = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if !said.contains("connected") {
        anyhow::bail!("adb connect {} did not take: {}", address, said);
    }

    config::FileConfig::update(|cfg| cfg.wifi_address = address.clone())?;
    println!("Connected to {}. The cable can come out.", address);
    println!(
        "The daemon reconnects to this address by itself whenever the cable is not in, \
         so this is a one-off — until the tablet reboots, which puts its adb back on USB \
         and means running this once more.\n\
         Wi-Fi is a fallback: the median latency matches the cable but single frames \
         arrive much later. `uscreen wifi --off` forgets the address."
    );
    Ok(())
}

/// The tablet's own address on the wireless network.
async fn tablet_ip(serial: &str) -> Option<String> {
    // `ip route` is present on every Android that adb can reach, and the
    // route to the default gateway carries the source address we want.
    // Asked for wlan0 first, since a tablet on USB may also have a tethering
    // interface whose address is useless here.
    for args in [
        vec!["-s", serial, "shell", "ip", "-f", "inet", "addr", "show", "wlan0"],
        vec!["-s", serial, "shell", "ip", "route", "get", "1.1.1.1"],
        vec!["-s", serial, "shell", "ip", "-f", "inet", "addr"],
    ] {
        let Ok(out) = adb_server::command().args(&args).output().await else {
            continue;
        };
        let text = String::from_utf8_lossy(&out.stdout);
        // "inet 192.168.1.42/24 …" or "… src 192.168.1.42 …"
        let mut words = text.split_whitespace().peekable();
        while let Some(w) = words.next() {
            if w != "inet" && w != "src" {
                continue;
            }
            let Some(value) = words.peek() else { continue };
            let ip = value.split('/').next().unwrap_or(value);
            if ip.starts_with("127.") || !ip.contains('.') {
                continue;
            }
            if ip.split('.').count() == 4 && ip.split('.').all(|o| o.parse::<u8>().is_ok()) {
                return Some(ip.to_string());
            }
        }
    }
    None
}

/// Set up the display this tablet had last time, before anything is built.
///
/// Without it the helper comes up with the previous tablet's mode and EDID,
/// the app reports the real panel a second later, and the whole pipeline is
/// torn down and rebuilt — twice, since the physical size arrives with it.
/// On a slow machine that was half a minute of black screen at every start.
fn apply_tablet_profile(
    serial: &str,
    hardware: &str,
    settings_tx: &watch::Sender<capture::EncoderSettings>,
    cli_rates: &CliRates,
) {
    let cfg = config::FileConfig::load();
    let profile = tablet_profile(&cfg, serial, hardware);
    let profile = profile.as_deref();
    let updated = capture::EncoderSettings::update(settings_tx, |settings| {
        cli_rates.apply(settings, &cfg, profile);
        settings.requested_fps.value = None;
        settings.requested_bitrate.value = None;
        if let Some(p) = profile.filter(|p| p.has_display()) {
            settings.width = p.width;
            settings.height = p.height;
            if p.width_mm > 0 && p.height_mm > 0 {
                settings.width_mm = p.width_mm;
                settings.height_mm = p.height_mm;
            }
        }
    });
    let Some(p) = profile else {
        // The model name is metadata. Port forwarding can proceed while
        // the device answers this first-time query.
        if !is_fake_serial(serial) {
            let serial = serial.to_string();
            let hardware = hardware.to_owned();
            tokio::spawn(async move {
                let Some((0, model)) = adb_shell_query(&serial, &["getprop", "ro.product.model"]).await else {
                    return;
                };
                let label = model.trim().to_owned();
                if label.is_empty() {
                    return;
                }
                if let Err(error) = config::FileConfig::update_async(move |cfg| {
                    let profile = cfg.tablets.entry(hardware).or_default();
                    if profile.label.is_empty() {
                        profile.label = label;
                    }
                }).await {
                    warn!("Failed to persist tablet label: {error:#}");
                }
            });
        }
        return;
    };
    if let Some(updated) = updated.filter(|_| p.has_display()) {
        info!(
            "Known tablet {}{}: {}x{} ({}x{} mm) — building the display for it straight away",
            serial,
            if p.label.is_empty() { String::new() } else { format!(" ({})", p.label) },
            updated.width, updated.height, updated.width_mm, updated.height_mm
        );
    }
}

fn tablet_profile<'a>(cfg: &'a config::FileConfig, serial: &str, hardware: &str)
    -> Option<std::borrow::Cow<'a, config::TabletProfile>>
{
    use std::borrow::Cow;
    let profile = cfg.tablets.get(hardware);
    let legacy = cfg.tablets.get(serial).filter(|_| hardware != serial);
    match (profile, legacy) {
        (Some(profile), Some(legacy)) => Some(Cow::Owned(profile.with_legacy_settings(legacy))),
        _ => profile.or(legacy).map(Cow::Borrowed),
    }
}

async fn serve_live_control(
    mut socket: tokio::net::UnixStream,
    extra: &ExtraSessionTemplate,
    primary: &watch::Sender<capture::EncoderSettings>,
    current: Option<&str>,
    hardware: &watch::Sender<Option<String>>,
    extras: &HashMap<String, ExtraSession>,
    owners: &HashMap<String, display_role::runtime_role::RuntimeRole>,
) {
    let result = match live_rates::receive(&mut socket).await {
        Ok(live_rates::Request::Reload(_)) if owners.values().any(|owner| owner.active()) => {
            Err(anyhow::anyhow!("An active tablet role owns listeners that cannot be transferred during live reload"))
        }
        Ok(live_rates::Request::Reload(request)) => {
            reload_host(&socket, extra, primary, current, hardware, extras, request.adb_libusb).await
        }
        Ok(live_rates::Request::Rates(edits)) => (|| {
            let text = std::fs::read_to_string(config::config_path()).context("Read committed video settings")?;
            let mut cfg: config::FileConfig = toml::from_str(&text).context("Read committed video settings")?;
            cfg.sanitize();
            anyhow::ensure!(edits.matches(&cfg), "Video settings changed before the daemon could apply them");
            let primary_profile = current.zip(hardware.borrow().as_deref())
                .and_then(|(serial, id)| tablet_profile(&cfg, serial, id));
            extra.cli_rates.apply_live(primary, edits, primary_profile.as_deref());
            for (serial, session) in extras {
                let profile = tablet_profile(&cfg, serial, &session.hardware);
                extra.cli_rates.apply_live(&session.settings_tx, edits, profile.as_deref());
            }
            for session in owners.values().filter_map(|owner| owner.extended()) {
                extra.cli_rates.apply_live(&session.settings_tx, edits, cfg.tablets.get(&session.hardware));
            }
            Ok(())
        })(),
        Err(error) => Err(error),
    };
    live_rates::reply(&mut socket, result).await;
}

async fn reload_host(
    socket: &tokio::net::UnixStream,
    extra: &ExtraSessionTemplate,
    primary: &watch::Sender<capture::EncoderSettings>,
    primary_serial: Option<&str>,
    primary_hardware: &watch::Sender<Option<String>>,
    sessions: &HashMap<String, ExtraSession>,
    adb_libusb: Option<bool>,
) -> Result<()> {
    use std::os::fd::AsFd;
    let image = daemon_handover::replacement_image()?;
    image.check_protocol().await?;
    let previous = reexec::Executable::current().context("Pin the current UScreen executable")?;
    let read_server = || -> Result<_> {
        let mut config: config::FileConfig = match std::fs::read_to_string(config::config_path()) {
            Ok(text) => toml::from_str(&text).context("Read the host configuration")?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => config::FileConfig::default(),
            Err(error) => return Err(error).context("Read the host configuration"),
        };
        config.sanitize();
        let mirrors: HashMap<_, _> = config.tablets.iter()
            .filter_map(|(id, profile)| Some((id.clone(), profile.mirror_source.clone()?))).collect();
        anyhow::ensure!(extra.mirror_sources.iter().all(|(hardware, source)| mirrors.get(hardware) == Some(source)),
            "An existing mirror was removed or its configured source changed");
        anyhow::ensure!(extra.server_settings.require_token || mirrors == extra.mirror_sources,
            "Enrolling a mirror requires tablet authentication");
        let primary_hardware = primary_hardware.borrow();
        let direct = primary_hardware.iter().chain(sessions.values().map(|session| &session.hardware));
        anyhow::ensure!(direct.into_iter().all(|hardware| !mirrors.contains_key(hardware)),
            "An active extended display cannot become a mirror during reload");
        let cards = vdisplay::evdi_cards();
        anyhow::ensure!(cards == extra.evdi_cards, "The EVDI card inventory changed");
        let on_disk = extra.server_options.resolve(&config, cards.len());
        let running = daemon_handover::ServerSettings {
            pen_only: *extra.mode_tx.borrow(), ..extra.server_settings
        };
        anyhow::ensure!(running == on_disk, "The host configuration differs from the running session");
        Ok((running, mirrors))
    };
    let (server, configured_mirrors) = read_server()?;

    let inventory = || -> Result<Vec<daemon_handover::Display>> {
        let mut displays = Vec::new();
        if server.pen_only {
            return Ok(displays);
        }
        if let Some(serial) = primary_serial {
            displays.push(daemon_handover::Display {
                instance: 0,
                card: extra.primary_card.borrow().context("Primary capture is still starting")?,
                serial: serial.to_owned(),
                hardware: primary_hardware.borrow().as_ref().context("Primary tablet identity is unknown")?.clone(),
                settings: primary.borrow().clone(),
            });
        }
        for (serial, session) in sessions {
            displays.push(daemon_handover::Display {
                instance: session.instance,
                card: session.card.borrow().with_context(|| format!("Capture slot {} is still starting", session.instance + 1))?,
                serial: serial.clone(),
                hardware: session.hardware.clone(),
                settings: session.settings_tx.borrow().clone(),
            });
        }
        displays.sort_unstable_by_key(|display| display.instance);
        Ok(displays)
    };
    let capture_slots = |displays: &[daemon_handover::Display]| {
        displays.iter().map(|display| (display.instance, display.card)).collect::<Vec<_>>()
    };
    // The ADB actor handles this request between reconciliation passes, so
    // neither the tablet assignments nor their forwards can change here.
    let before = capture::CaptureExport::for_slots(&capture_slots(&inventory()?))?;
    let helper = &extra.cap_template.helper_path;
    // Reject an installed helper change while all running streams still have
    // their input gates and encoders. Adoption checks the image again after exec.
    before.check_helper_image(helper)?;
    let _paused = tokio::time::timeout(Duration::from_secs(8), extra.admission.pause())
        .await.context("Timed out draining input and encoder operations")?;
    let (current_server, current_mirrors) = read_server()?;
    anyhow::ensure!(server == current_server && configured_mirrors == current_mirrors,
        "The host configuration changed while draining");
    let displays = inventory()?;
    let captures = capture::CaptureExport::for_slots(&capture_slots(&displays))?;
    anyhow::ensure!(before.records == captures.records, "Capture helpers changed while draining");
    captures.check_helper_image(helper)?;
    for display in &displays {
        capture::CaptureExport::check_active_settings(display.instance, &display.settings)?;
    }
    drop(before);

    let mut mirrors: Vec<_> = extra.mirrors.iter().collect();
    mirrors.sort_unstable_by_key(|(_, viewer)| viewer.instance);
    let mirrors: Vec<_> = mirrors.into_iter().map(|(hardware, _)| hardware.clone()).collect();
    let owners = handover_input_owners(extra.slot_count, &mirrors);
    let slots: Vec<_> = owners.iter().map(|owner| {
        let slot = match owner {
            input::handover::Owner::Display { slot } => &extra.input_slots[*slot as usize],
            input::handover::Owner::Mirror { hardware, .. } => &extra.mirror_controls[hardware].device_slot,
        };
        (owner, slot)
    }).collect();
    let inputs = tokio::time::timeout(Duration::from_secs(3), input::handover::Export::quiesce(&slots))
        .await.context("Timed out draining input device setup")??;
    let retained: Vec<_> = captures.records.iter().map(|capture| capture.helper.pid).collect();
    helper_process::drain_other_children(&retained).await.context("Drain background processes before reload")?;
    let snapshot = daemon_handover::Snapshot {
        server, app_package: extra.app_package.clone(),
        token: extra.token.clone(), media_token: extra.media_token.clone(),
        displays, captures: captures.records, inputs: inputs.records, has_reply: true,
    };
    let descriptors: Vec<_> = captures.descriptors.iter().chain(&inputs.descriptors).map(AsFd::as_fd)
        .chain(std::iter::once(socket.as_fd())).collect();
    info!("Handing off {} active displays to the installed UScreen image", snapshot.displays.len());
    reexec::exec(&image, &previous, &snapshot, &descriptors, &daemon_handover::arguments(), adb_libusb)
        .map(|never| match never {}).context("Execute the installed UScreen image")
}

#[derive(Default)]
struct CliRates {
    fps: Option<u32>,
    bitrate: Option<u32>,
    quality: Option<u32>,
    stream_scale: Option<u32>,
    tablet_software_avc: bool,
    tablet_hevc_vaapi: bool,
}

fn save_tablet_rates(
    profile: &mut config::TabletProfile,
    current: &capture::EncoderSettings,
    previous: &capture::EncoderSettings,
    cli_fps_override: bool,
    cli_bitrate_override: bool,
) {
    if let Some(panel_fps) = current.panel_fps {
        profile.panel_fps = Some(panel_fps);
    }
    if let Some(value) = current.requested_fps.value
        .filter(|_| !cli_fps_override && current.requested_fps != previous.requested_fps)
    {
        profile.fps = Some(value);
    }
    if let Some(value) = current.requested_bitrate.value
        .filter(|_| !cli_bitrate_override && current.requested_bitrate != previous.requested_bitrate)
    {
        profile.bitrate = Some(value);
    }
}

impl CliRates {
    fn apply_live(
        &self,
        sender: &watch::Sender<capture::EncoderSettings>,
        edits: live_rates::RateEdits,
        profile: Option<&config::TabletProfile>,
    ) {
        capture::EncoderSettings::update(sender, |settings| {
            if let Some(fps) = edits.fps.filter(|_| self.fps.is_none()) {
                settings.fps_global_auto = fps == config::AUTO_FPS;
                if profile.and_then(|p| p.fps).is_none() && settings.requested_fps.value.is_none() {
                    settings.fps_choice = fps;
                }
            }
            if let Some(bitrate) = edits.bitrate.filter(|_| self.bitrate.is_none()
                && profile.and_then(|p| p.bitrate).is_none() && settings.requested_bitrate.value.is_none())
            {
                settings.bitrate = bitrate;
            }
            if let Some(quality) = edits.quality.filter(|_| self.quality.is_none()
                && profile.and_then(|p| p.quality).is_none())
            {
                settings.quality = quality;
            }
        });
    }

    fn apply(
        &self,
        settings: &mut capture::EncoderSettings,
        cfg: &config::FileConfig,
        profile: Option<&config::TabletProfile>,
    ) {
        // A reused capture slot can still carry the previous tablet's values.
        settings.tablet_software_avc = self.tablet_software_avc
            && profile.and_then(|p| p.low_bitrate_software_avc) == Some(true);
        settings.tablet_hevc_vaapi = self.tablet_hevc_vaapi
            && profile.and_then(|p| p.hevc_vaapi) == Some(true);
        settings.fps_choice = config::sanitize_fps(profile.and_then(|p| p.fps).or(self.fps).unwrap_or(cfg.fps));
        settings.fps_global_auto = cfg.fps == config::AUTO_FPS && self.fps.is_none();
        settings.panel_fps = profile.and_then(|p| p.panel_fps)
            .filter(|&fps| fps >= config::MIN_FPS).map(|fps| fps.min(config::MAX_FPS));
        settings.bitrate = profile.and_then(|p| p.bitrate).or(self.bitrate).unwrap_or(cfg.bitrate);
        settings.quality = profile.and_then(|p| p.quality).or(self.quality).unwrap_or(cfg.quality);
        settings.stream_scale = profile.and_then(|p| p.stream_scale)
            .or(self.stream_scale).unwrap_or(cfg.stream_scale).max(1);
    }
}

fn valid_android_package(package: &str) -> bool {
    package.contains('.') && package.split('.').all(|part| {
        part.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
            && part.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    })
}

async fn app_running(serial: &str, package: &str) -> Option<bool> {
    let (code, text) = adb_shell_query(serial, &["pidof", package]).await?;
    match code {
        0 => Some(text.split_whitespace().any(|pid| pid.parse::<u32>().is_ok())),
        1 if text.trim().is_empty() => Some(false),
        _ => None,
    }
}

/// Installed for automatic launch, visible for manual use. A failed query can
/// leave a previous observation intact but cannot admit a new tablet.
async fn app_available(serial: &str, package: &str, auto_launch: bool) -> Option<bool> {
    if !auto_launch {
        return app_visible(serial, package).await;
    }
    if !valid_android_package(package) {
        return None;
    }
    // Legacy ADB shells can report a successful client exit even if the remote
    // operation failed or its output was interrupted. Check Android's exit code.
    let command = format!("pm path {package}; printf '\\n{PACKAGE_PROBE_STATUS}%s\\n' \"$?\"");
    let (code, text) = adb_shell_query(serial, &[&command]).await?;
    if code != 0 {
        return None;
    }
    parse_package_probe_result(&text)
}

const PACKAGE_PROBE_STATUS: &str = "USCREEN_PACKAGE_STATUS=";

fn parse_package_probe_result(text: &str) -> Option<bool> {
    let (output, status) = text.strip_suffix('\n')?.rsplit_once('\n')?;
    match status.trim_end_matches('\r').strip_prefix(PACKAGE_PROBE_STATUS)? {
        "0" if output.lines().any(|line| line.starts_with("package:/")) => Some(true),
        "1" if output.trim().is_empty() => Some(false),
        _ => None,
    }
}

async fn app_visible(serial: &str, package: &str) -> Option<bool> {
    let (code, text) = adb_shell_query(serial, &["dumpsys", "activity", "-p", package, "activities"]).await?;
    if code != 0 {
        return None;
    }
    parse_app_visibility(&text, package)
}

/// Android can keep the process and foreground service alive after Back or
/// Home. The Activity owns the control and video connections until onStop.
fn parse_app_visibility(text: &str, package: &str) -> Option<bool> {
    if !text.lines().any(|line| line.starts_with("ACTIVITY MANAGER ACTIVITIES")) {
        return None;
    }
    let mut observed = false;
    let mut has_activity = false;
    let component = format!(" {package}/");
    for line in text.lines().map(str::trim_start) {
        has_activity |= line.starts_with("* Hist") && line.contains(&component);
        // New Android releases distinguish requested visibility from the
        // last composed frame. Older releases report it on the keysPaused line.
        let visibility = if line.starts_with("mVisibleRequested=") {
            line.split_whitespace().next()
                .and_then(|field| field.strip_prefix("mVisibleRequested="))
        } else if line.starts_with("keysPaused=") {
            line.split_whitespace().find_map(|field| field.strip_prefix("visible="))
        } else {
            None
        };
        match visibility {
            Some("true") => return Some(true),
            Some("false") => observed = true,
            _ => {}
        }
    }
    if observed || !has_activity { Some(false) } else { None }
}

const ADB_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);

async fn adb_output(command: &mut tokio::process::Command) -> Result<std::process::Output> {
    adb_output_with_timeout(command, ADB_COMMAND_TIMEOUT).await
}

async fn adb_output_with_timeout(command: &mut tokio::process::Command, timeout: Duration) -> Result<std::process::Output> {
    command.kill_on_drop(true);
    Ok(tokio::time::timeout(timeout, command.output())
        .await.with_context(|| format!("ADB command did not finish within {} seconds", timeout.as_secs()))??)
}

async fn adb_shell_query(serial: &str, args: &[&str]) -> Option<(i32, String)> {
    let out = adb_output(adb_server::command()
        .args(["-s", serial, "shell"]).args(args)).await.ok()?;
    if !out.stderr.is_empty() {
        return None;
    }
    Some((out.status.code()?, String::from_utf8_lossy(&out.stdout).into_owned()))
}

/// Measured on a quiet network: the median roughly doubles, but the 95th
/// percentile goes from about 28ms to over 150ms and individual frames have
/// been seen at three quarters of a second. Worth saying out loud, because
/// "it works" and "it is pleasant to draw on" are not the same claim.
fn announce_transport(serial: &str) {
    if transport_of(serial) == Transport::Network {
        warn!("Running over network ADB. Wireless links can stutter under load.");
    }
}

fn mirror_monitor_number(base_port: u16, port: u16) -> u16 {
    (port - base_port) / 2 + 1
}

fn select_mirror_source<'a>(
    preferred: &str,
    sources: &'a [(config::MirrorSourceId, u16)],
    selected: &mut Option<config::MirrorSourceId>,
    displayed: Option<&config::MirrorSourceId>,
    command: Option<input::MirrorSelection>,
) -> Option<&'a (config::MirrorSourceId, u16)> {
    let next = command == Some(input::MirrorSelection::Next);
    if let Some(input::MirrorSelection::Source(source)) = command {
        *selected = Some(source);
    }
    let find_source = |source: &config::MirrorSourceId| {
        sources.iter().position(|(id, _)| id == source)
    };
    let preferred = selected.as_ref().and_then(find_source)
        .or_else(|| sources.iter().position(|(id, _)| id.name() == preferred));
    if next && sources.len() > 1 {
        let current = displayed.and_then(find_source).or(preferred);
        let index = current.map_or(0, |index| (index + 1) % sources.len());
        *selected = Some(sources[index].0.clone());
        return Some(&sources[index]);
    }
    sources.get(preferred.unwrap_or(0))
}

#[allow(clippy::too_many_arguments)]
async fn reconcile_mirror(
    serial: &str,
    transport_id: Option<u64>,
    source: Option<MirrorSource<'_>>,
    control: &MirrorControl,
    previous: Option<MirrorRoute>,
    refresh: bool,
    auto_launch: bool,
    package: &str,
    speaker_route: SpeakerRoute,
    mut wlan_fallback: Option<&mut WlanFallback<'_>>,
) -> (Option<MirrorRoute>, bool) {
    let control_port = control.port;
    let Some(source) = source else {
        control.clear_video_relay();
        control.set_codec(None);
        control.target.send_if_modified(|target| target.take().is_some());
        if let Some(old) = previous {
            if !release_forwarding(serial, transport_id, old.forward_port, control_port).await {
                return (previous, false);
            }
        }
        return (None, false);
    };
    let on_pan = speaker_route.is_pan();
    let next = control.route(&source, transport_id, on_pan);
    if previous.is_none_or(|old| old.transport_id != next.transport_id) {
        // The new reverse mapping must be committed before background
        // connections can learn the new route's audio policy.
        control.set_speaker_route(SpeakerRoute::Unspecified);
    }
    let MirrorSource { name: source, video_port, target, on_demand, .. } = source;
    let rebind = previous != Some(next);
    if rebind && defer_wlan(&mut wlan_fallback, false).await {
        return (previous, false);
    }
    let restart_pending = control.restart_pending();
    let relay = control.video_relay.as_ref().filter(|relay| relay.port == next.forward_port);
    let relay_ready = relay.is_none_or(|relay| relay.is_selected(video_port));
    if !rebind && !refresh && !restart_pending && relay_ready {
        control.set_codec(Some(next.codec));
        control.set_speaker_route(speaker_route);
        control.target.send_if_modified(|current| replace_if_different(current, target));
        return (previous, false);
    }

    if rebind {
        control.target.send_if_modified(|target| target.take().is_some());
    }
    // An on-demand encoder and a Bluetooth delivery may need more time for
    // the first presented frame than joining an already shared full stream.
    let first_frame_timeout = if on_demand && on_pan {
        // The preview writer allows eight seconds for the first IDR. Leave
        // time for the tablet to render it and send the control response.
        Duration::from_secs(9)
    } else {
        Duration::from_secs(if on_demand { 5 } else { 3 })
    };
    let current_relay = relay.filter(|relay| previous.is_some_and(|old| {
        old.can_switch_warm(next) && old.forward_port == next.forward_port && relay.is_selected(old.video_port)
    }));
    let fast_switch_failed = if let Some(relay) = current_relay.filter(|_| {
        rebind && !restart_pending && control.video_switch.can_restart()
    }) {
        // The saved forward still points to this mirror's relay. The old
        // video socket keeps its source. The restarted one may open the new
        // source only with this mirror's credential, on this route revision.
        control.restart_pending.store(true, std::sync::atomic::Ordering::Relaxed);
        let destination = relay.select(video_port);
        if control.video_switch.restart(first_frame_timeout).await && destination.connected() {
            control.finish_warm_switch(next, speaker_route, target);
            info!(%serial, %source, video_port, forward_port = next.forward_port,
                "Tablet mirror switched video source on its fixed ADB port");
            return (Some(next), false);
        }
        relay.clear();
        warn!(%serial, %source, "Tablet mirror did not confirm presentation on its fixed ADB port");
        true
    } else {
        false
    };

    let Some(list) = adb_reverse_list(serial, transport_id).await else {
        // A failed read cannot tell us whether the forwards still exist.
        // Forgetting a confirmed route here forces a rebind and app restart
        // on the next successful check, even when neither forward changed.
        return (previous.filter(|route| !fast_switch_failed && (*route == next || route.same_transport(next))), false);
    };
    let repair = fast_switch_failed || !relay_ready || !reverse_present(&list, next.forward_port, control_port);
    if repair {
        control.target.send_if_modified(|target| target.take().is_some());
    }
    let can_pause = previous.is_some_and(|old| {
        old.video_port != video_port && old.can_switch_warm(next)
            && reverse_present(&list, old.forward_port, control_port)
    }) && !restart_pending && !fast_switch_failed && control.video_switch.available();
    // ADB multiplexes video and control over one PAN link. Allow time for
    // queued video to clear before restarting an otherwise healthy Activity.
    let switch_timeout = if on_pan { Duration::from_secs(4) } else { ADB_COMMAND_TIMEOUT };
    let paused = if can_pause {
        // If the ACK or a subsequent reverse operation is lost, the app may
        // still be paused. Retain the cold restart obligation until resume.
        control.restart_pending.store(true, std::sync::atomic::Ordering::Relaxed);
        let paused = control.video_switch.pause(switch_timeout).await;
        if paused.is_none() {
            warn!(%serial, %source, "Tablet mirror did not confirm video pause");
        }
        paused
    } else {
        None
    };
    let repair_route = rebind || repair;
    let destination = if repair_route {
        // ADB replaces its host allowlist before Android applies the reverse.
        // Stop a cold client before replacing that pair so its old video or
        // control sockets cannot race the update with their reconnect loop.
        let forwarding = if let Some(old) = previous.filter(|_| paused.is_some()) {
            // Pause was confirmed on the control connection and both old
            // forwards were present. Replace only the video port if needed.
            if old.forward_port == next.forward_port {
                Ok(())
            } else {
                let (device, host) = reverse_ports(next.forward_port, control_port)[0];
                set_adb_reverse(serial, device, host, switch_timeout).await
            }
        } else {
            if defer_wlan(&mut wlan_fallback, false).await {
                return (previous, false);
            }
            if !control.stop_for_rebind(serial, package).await {
                return (None, false);
            }
            control.clear_video_relay();
            if defer_wlan(&mut wlan_fallback, false).await {
                return (None, false);
            }
            // Android lists listeners from all transports using its own IDs.
            // Reassert both forwards on the selected transport when repairing cold.
            setup_cold_mirror_forwarding(serial, transport_id, next.forward_port, control_port, on_pan).await
        };
        if let Err(error) = forwarding {
            warn!(%serial, %source, warm = paused.is_some(), "Could not route tablet mirror: {error:#}");
            // The video port can already have changed while replacing the
            // control port failed. Force the next poll to verify both again.
            return (None, false);
        }
        if relay.is_none() {
            control.clear_video_relay();
        }
        relay.map(|relay| relay.select(video_port))
    } else {
        None
    };
    if let Some(paused) = paused {
        if paused.resume(first_frame_timeout).await && destination.as_ref().is_none_or(|route| route.connected()) {
            control.finish_warm_switch(next, speaker_route, target);
            info!(%serial, %source, video_port, "Tablet mirror switched video source after confirming pause");
            return (Some(next), false);
        }
        warn!(%serial, %source, "Tablet mirror did not confirm presentation after video resume");
        if !control.stop_for_rebind(serial, package).await {
            return (None, false);
        }
        control.clear_video_relay();
        // A failed resume may include losing the original control connection.
        // Reestablish the whole pair before starting a replacement Activity.
        if let Err(error) = setup_cold_mirror_forwarding(serial, transport_id, next.forward_port, control_port, on_pan).await {
            warn!(%serial, "Could not restore tablet mirror after failed video resume: {error:#}");
            return (None, false);
        }
        if let Some(relay) = relay {
            relay.select(video_port);
        }
    }
    let start_app = repair_route || restart_pending
        || (auto_launch && app_running(serial, package).await == Some(false));
    if start_app && defer_wlan(&mut wlan_fallback, false).await {
        return (None, false);
    }
    // Publish the committed codec and audio policy before Android opens
    // its authenticated connections.
    control.set_codec(Some(next.codec));
    control.set_speaker_route(speaker_route);
    if start_app {
        if !deliver_app_session(serial, Some(&control.video_token), Some(&control.speaker_token),
            Some(&control.input_token), package, AppLaunch::Resume, wlan_fallback).await
        {
            return (None, false);
        }
        control.restart_pending.store(false, std::sync::atomic::Ordering::Relaxed);
        if repair_route {
            info!(%serial, %source, video_port, forward_port = next.forward_port, "Tablet mirror routed to active display");
        }
    }
    control.target.send_if_modified(|current| replace_if_different(current, target));
    (Some(next), start_app)
}

fn replace_if_different<T: PartialEq>(value: &mut T, next: T) -> bool {
    if *value == next {
        return false;
    }
    *value = next;
    true
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AppLaunch {
    None,
    Resume,
    ReconnectTransport(u64),
    Restart,
}

#[allow(clippy::too_many_arguments)]
async fn on_tablet_connected(
    serial: &str,
    video_port: u16,
    input_port: u16,
    capture: &watch::Sender<bool>,
    launch: AppLaunch,
    token: Option<&str>,
    media_token: Option<&str>,
    app_package: &str,
    camera_sync: Option<(&watch::Sender<Option<CameraSyncRoute>>, CameraSyncRoute)>,
    speaker: Option<(&watch::Sender<SpeakerRoute>, SpeakerRoute)>,
) -> bool {
    // Slot ownership and profile are already committed. Let EVDI and RandR
    // initialize while ADB sets up the forwards and launches the Activity.
    capture.send_if_modified(|present| replace_if_different(present, true));
    match setup_adb_forwarding(serial, video_port, input_port, "").await {
        Ok(_) => {
            info!("ADB port forwarding set up ({}, {})", video_port, input_port);
            // Rebinding ADB reverse changes future sockets only. When the
            // old transport remains connected, restart this tablet's app
            // so its existing video, input and media sockets use the new link.
            if launch == AppLaunch::Restart && !matches!(
                adb_shell_query(serial, &["am", "force-stop", app_package]).await,
                Some((0, _))
            ) {
                warn!(%serial, "Could not reopen tablet sessions after Bluetooth ADB handoff");
                return false;
            }
            if let Some((route_tx, selected)) = speaker {
                route_tx.send_if_modified(|route| replace_if_different(route, selected));
            }
            if let Some((route, candidate)) = camera_sync {
                // Confirm before the Activity can open its new camera socket.
                // Early autonomous reconnects keep the normal periodic IDR.
                candidate.confirm(route, video_port, input_port).await;
            }
            let delivered = deliver_app_session(serial, token, media_token, None, app_package, launch, None).await;
            delivered || !matches!(launch, AppLaunch::ReconnectTransport(_))
        }
        Err(e) => {
            warn!("ADB forwarding failed: {}", e);
            false
        }
    }
}

/// Start (or re-front) the app, handing it the session token as an intent
/// extra. The activity is singleTask, so a running app receives it through
/// onNewIntent rather than being restarted.
///
/// The command goes to `adb shell` on stdin, not as arguments. Anything in
/// argv is readable by every local process for as long as the adb client
/// runs (/proc/<pid>/cmdline is world-readable), which would hand the token
/// to exactly the attacker it exists to keep out — and a failed auth on the
/// control socket can make the daemon spawn this on demand.
async fn deliver_app_session(serial: &str, token: Option<&str>, media_token: Option<&str>,
    control_token: Option<&str>, app_package: &str, mode: AppLaunch,
    mut wlan_fallback: Option<&mut WlanFallback<'_>>) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    const SPEAKER_READY: &[u8] = b"USCREEN_SPEAKER_READY\n";
    let launch = mode != AppLaunch::None;
    if !launch && media_token.is_none() {
        return true;
    }
    let mut cmd = String::new();
    let pan_updates = if launch && media_token.is_some() {
        wlan_fallback.as_ref().and_then(|fallback| fallback.pan_updates()
            .map(|updates| (updates, fallback.listing_started)))
    } else {
        None
    };
    if let Some(secret) = media_token {
        // This receiver requires the shell's DUMP permission. The ordinary
        // exported launcher Activity must never accept a media secret.
        cmd.push_str(&format!("am broadcast -f 0x20 -a com.uscreen.MEDIA_SESSION -n {app_package}/com.uscreen.MediaSessionReceiver --es secret "));
        cmd.push_str(secret);
        cmd.push_str(" >/dev/null 2>&1\n");
    }
    if pan_updates.is_some() {
        cmd.push_str("printf 'USCREEN_SPEAKER_READY\\n'\n");
    }
    let speaker_end = cmd.len();
    if launch {
        cmd.push_str(&format!("am start -n {app_package}/com.uscreen.MainActivity"));
        if let Some(t) = token {
            cmd.push_str(" --es token ");
            cmd.push_str(t);
        }
        if let Some(t) = control_token {
            cmd.push_str(" --es control_token ");
            cmd.push_str(t);
        }
        if let AppLaunch::ReconnectTransport(id) = mode {
            cmd.push_str(&format!(" --el transport_handoff {id}"));
        }
        cmd.push_str(" >/dev/null 2>&1\n");
    }
    // Transport recovery retries if Android could not start the Activity.
    cmd.push_str(if matches!(mode, AppLaunch::ReconnectTransport(_)) { "exit $?\n" } else { "exit\n" });

    let child = adb_server::command()
        .args(["-s", serial, "shell"])
        .stdin(std::process::Stdio::piped())
        .stdout(if pan_updates.is_some() { std::process::Stdio::piped() } else { std::process::Stdio::null() })
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn();
    let mut child = match child {
        Ok(c) => c,
        Err(e) => {
            warn!("Could not run adb: {}", e);
            return false;
        }
    };
    let Some(mut stdin) = child.stdin.take() else { return false };
    let mut stdout = child.stdout.take();
    let result = tokio::time::timeout(Duration::from_secs(15), async {
        let payload = if let Some((mut updates, listing_started)) = pan_updates {
            // Hold the Activity command until the provisioning phase ends.
            // Both phases stay on the same ADB transport even if its serial
            // gets reused. The marker is emitted even on older apps that do
            // not support the media broadcast.
            let Some(stdout) = stdout.as_mut() else { return Ok(false) };
            stdin.write_all(&cmd.as_bytes()[..speaker_end]).await?;
            let confirmed = async {
                if updates.wait_for(|state| state.confirmed_since(listing_started)).await.is_err() {
                    std::future::pending::<()>().await;
                }
            };
            let mut ready = [0; SPEAKER_READY.len()];
            tokio::select! {
                _ = confirmed => {
                    if let Some(fallback) = &mut wlan_fallback { fallback.deferred = true; }
                    return Ok(false);
                }
                read = stdout.read_exact(&mut ready) => { read?; }
            }
            if ready.as_slice() != SPEAKER_READY || defer_wlan(&mut wlan_fallback, true).await {
                return Ok(false);
            }
            &cmd.as_bytes()[speaker_end..]
        } else {
            cmd.as_bytes()
        };
        stdin.write_all(payload).await?;
        stdin.shutdown().await?;
        drop(stdin);
        child.wait().await.map(|status| status.success())
    }).await;
    match result {
        Ok(Ok(true)) => {
            if launch { info!("UScreen app launched on tablet"); }
            true
        }
        Ok(Ok(false)) if wlan_fallback.is_some_and(|fallback| fallback.deferred) => false,
        _ => {
            warn!("Could not deliver the UScreen session to the tablet");
            false
        }
    }
}

/// Serial of the first fully-online device, or `None`.
///
/// Deliberately not `adb get-state`: that command fails outright with
/// "more than one device/emulator" as soon as a second device (a phone, an
/// emulator) is attached, which used to turn plug-and-play off with no
/// indication of why.
/// How the tablet is reached. Nothing in the pipeline is tied to either — it
/// speaks to whatever adb is connected to — but the difference is worth a
/// dozen milliseconds, so it is worth naming.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Transport {
    Usb,
    Network,
}

impl Transport {
    fn label(self) -> &'static str {
        match self {
            Transport::Usb => "USB",
            Transport::Network => "Network",
        }
    }
}

/// A network device's serial is its `host:port`, or — for Android 11's
/// wireless debugging, which adb finds by mDNS — a name like
/// `adb-R52WA0A0KED-aBcDeF._adb-tls-connect._tcp`, which has no colon. A USB
/// serial is neither. That is the whole distinction adb gives us without a
/// second call.
pub fn is_network_serial(serial: &str) -> bool {
    serial.contains(':') || serial.contains("._adb")
}

fn transport_of(serial: &str) -> Transport {
    if is_network_serial(serial) {
        Transport::Network
    } else {
        Transport::Usb
    }
}

fn preview_link_has_headroom(serial: &str, link: Option<&bluetooth::AdbLink>, local_adb: bool) -> bool {
    local_adb && (!is_network_serial(serial) || matches!(link, Some(bluetooth::AdbLink::NonPan)))
}

#[derive(Clone, PartialEq, Eq)]
struct CameraSyncBinding {
    serial: String,
    transport_id: u64,
    usb_path: Option<String>,
    generation: u64,
}

impl CameraSyncBinding {
    fn from_device(device: &AdbDevice, link: Option<&bluetooth::AdbLink>, generation: u64) -> Option<Self> {
        let transport_id = device.transport_id?;
        let usb_path = if is_network_serial(&device.serial) {
            if device.has_usb_path || !matches!(link, Some(bluetooth::AdbLink::NonPan)) {
                return None;
            }
            None
        } else {
            Some(device.usb_path.clone()?)
        };
        Some(Self { serial: device.serial.clone(), transport_id, usb_path, generation })
    }

    fn matches(&self, rows: &[u8]) -> bool {
        let text = String::from_utf8_lossy(rows);
        let mut devices = text.lines().filter_map(ready_adb_device).filter(|device| device.serial == self.serial);
        devices.next().is_some_and(|device| device.transport_id == Some(self.transport_id)
            && device.has_usb_path == self.usb_path.is_some() && device.usb_path == self.usb_path)
            && devices.next().is_none()
    }
}

pub(crate) struct CameraSyncRoute {
    binding: CameraSyncBinding,
    tracked: adb_server::TrackedDevices,
}

impl CameraSyncRoute {
    pub(crate) fn is_current(&self) -> bool {
        self.tracked.matches(self.binding.generation, |rows| self.binding.matches(rows))
    }

    async fn confirm(self, route: &watch::Sender<Option<Self>>, video: u16, input: u16) {
        let serial = self.binding.serial.clone();
        let query = adb_server::reverse_listing(&serial, self.binding.transport_id);
        self.confirm_after(route, query, video, input).await;
    }

    async fn confirm_after(
        self,
        route: &watch::Sender<Option<Self>>,
        query: impl std::future::Future<Output = Result<Option<String>>>,
        video: u16,
        input: u16,
    ) {
        // On the local USB Pads read-only reverse listings take under 6 ms.
        // A slow or unsupported optional proof must let the normal launch proceed.
        if self.is_current()
            && matches!(tokio::time::timeout(Duration::from_millis(100), query).await,
                Ok(Ok(Some(rows))) if reverse_present(&rows, video, input) && self.is_current())
        {
            route.send_replace(Some(self));
        }
    }
}

fn has_camera_pan_alias(serial: &str, hardware_ids: &HashMap<String, String>, links: &HashMap<String, bluetooth::AdbLink>) -> bool {
    let hardware = hardware_id(serial, hardware_ids);
    links.iter().any(|(alias, link)| link.is_pan() && hardware_ids.get(alias).is_some_and(|id| id == hardware))
}

fn camera_sync_needs_background_proof(transport: &str, route: &watch::Sender<Option<CameraSyncRoute>>) -> bool {
    // USB-only selection hides possible PAN aliases. A restored reverse
    // listing is device-wide; only our own checked setup can approve it here.
    transport != "usb" && route.borrow().is_none()
}

fn revoke_camera_sync_route(route: &watch::Sender<Option<CameraSyncRoute>>, candidate: Option<&CameraSyncBinding>) {
    route.send_if_modified(|active| {
        if active.as_ref().is_some_and(|route| Some(&route.binding) != candidate || !route.is_current()) {
            *active = None;
            true
        } else {
            false
        }
    });
}

fn speaker_route_for(
    serial: &str,
    link: Option<&bluetooth::AdbLink>,
    local_adb: bool,
    transport_id: Option<u64>,
) -> SpeakerRoute {
    match link {
        Some(bluetooth::AdbLink::Pan(_)) => SpeakerRoute::BluetoothPan,
        Some(bluetooth::AdbLink::NonPan)
            if local_adb && is_network_serial(serial) && transport_id.is_some() =>
        {
            SpeakerRoute::ConfirmedNetwork
        }
        _ => SpeakerRoute::Unspecified,
    }
}

/// Pick the tablet to drive, preferring USB.
///
/// Both can be present at once — `adb tcpip` leaves the cable working — and
/// the order adb happens to list them in is not something to hang a latency
/// difference on. USB wins whenever it is there.
fn is_fake_serial(serial: &str) -> bool {
    std::env::var("USCREEN_FAKE_TABLET")
        .map(|f| f.split(',').any(|x| x.trim() == serial))
        .unwrap_or(false)
}

/// Which of the attached devices to drive.
///
/// Stay with the one already in use for as long as it is still attached.
/// adb lists two devices in no fixed order, and taking `first()` on every
/// poll meant that any reshuffle — a phone's USB re-enumerating when its
/// screen sleeps is enough — looked like a different tablet being plugged in:
/// the port forwards moved, the stream on the real tablet froze on its last
/// frame, and the app went black when it reconnected. That is the shape of
/// the black screen in #10, reported with two Samsung devices attached.
///
/// An eligible device can have a preferred slot or no preference. A device
/// already running in an extra slot is ineligible for promotion.
fn pick_device(
    devices: &[String],
    current: Option<&str>,
    preferred: impl Fn(&str) -> Option<u32>,
    available: impl Fn(&str) -> bool,
) -> Option<String> {
    if let Some(cur) = current {
        if devices.iter().any(|d| d == cur) {
            return Some(cur.to_string());
        }
    }
    devices.iter().find(|serial| available(serial) && preferred(serial) == Some(0))
        .or_else(|| devices.iter().find(|serial| available(serial) && preferred(serial).is_none()))
        .cloned()
}

fn extra_display_slot(
    capacity: u32,
    preferred: Option<u32>,
    used: impl Fn(u32) -> bool,
    reserved: impl Fn(u32) -> bool,
) -> Option<u32> {
    preferred.filter(|slot| (1..capacity).contains(slot) && !used(*slot))
        .or_else(|| (1..capacity).find(|slot| !used(*slot) && !reserved(*slot)))
}

fn free_role_slot(
    cfg: &config::FileConfig, hardware: &str, capacity: u32, preferred: Option<u32>,
    occupied: impl Fn(u32) -> bool,
) -> Option<u32> {
    extra_display_slot(capacity, preferred,
        |slot| occupied(slot) || !display_role::permits_slot(cfg, hardware, slot), |_| false)
}

fn eligible_tablets(
    devices: Vec<String>,
    app_states: &std::collections::HashMap<String, Option<bool>>,
    assigned: impl Fn(&str) -> bool,
) -> Vec<String> {
    devices.into_iter()
        .filter(|serial| is_fake_serial(serial)
            || app_states.get(serial).copied().flatten().unwrap_or_else(|| assigned(serial)))
        .collect()
}

const MIRROR_SCAN_INTERVAL: Duration = Duration::from_secs(10);
const WLAN_STANDBY_RETRY_INTERVAL: Duration = Duration::from_secs(60);
const PAN_VERIFICATION_GRACE: Duration = Duration::from_millis(250);
const PAN_TRANSPORT_SETTLE: Duration = Duration::from_millis(300);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MirrorReconnectJob {
    Pan,
    Discovery,
}

#[derive(Default)]
struct MirrorReconnect {
    last_scan: Option<Instant>,
    shared: Arc<std::sync::Mutex<MirrorReconnectState>>,
    pan_job: Option<tokio::task::JoinHandle<()>>,
    discovery_job: Option<tokio::task::JoinHandle<()>>,
}

#[derive(Default)]
struct MirrorReconnectState {
    last_offer: Option<adb_mdns::Offer>,
    remembered_pan: BTreeMap<String, RememberedPan>,
    last_pan: Option<String>,
    unconfirmed: VecDeque<UnconfirmedMirror>,
    attached: Vec<String>,
    live: HashSet<String>,
    usb_standby: HashMap<String, UsbStandby>,
}

struct UsbStandby {
    transport_id: u64,
    retry_after: HashMap<SocketAddr, Instant>,
}

struct RememberedPan {
    endpoint: SocketAddr,
    retry_after: Option<Instant>,
    allow_early_retry: bool,
    verification: watch::Sender<PanVerification>,
}

#[derive(Clone, Copy)]
enum PanVerification {
    Idle,
    InProgress(Instant),
    Confirmed(Instant),
}

impl PanVerification {
    fn confirmed_since(&self, since: Instant) -> bool {
        matches!(*self, Self::Confirmed(at) if at >= since)
    }
}

impl RememberedPan {
    fn new(endpoint: SocketAddr) -> Self {
        Self { endpoint, retry_after: None, allow_early_retry: false,
            verification: watch::channel(PanVerification::Idle).0 }
    }

    fn cooldown_elapsed(&self, now: Instant) -> bool {
        self.retry_after.is_none_or(|after| now >= after)
    }

    fn can_attempt(&self, now: Instant) -> bool {
        self.cooldown_elapsed(now) || (self.allow_early_retry
            && matches!(*self.verification.borrow(), PanVerification::Confirmed(_)))
    }

    fn begin_attempt(&mut self, now: Instant) -> Instant {
        // A confirmed return gets one extra chance during the cooldown.
        // Failures and repeated flaps must still wait for the full interval.
        self.allow_early_retry = self.cooldown_elapsed(now);
        let retry_after = now + MIRROR_SCAN_INTERVAL;
        self.retry_after = Some(retry_after);
        self.verification.send_replace(PanVerification::Idle);
        retry_after
    }
}

#[derive(Clone, Eq, PartialEq)]
enum MirrorReconnectTarget {
    Discovery(adb_mdns::Offer),
    Pan { hardware: String, endpoint: SocketAddr },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MirrorProbe {
    Verified,
    Unavailable,
    WrongHardware,
}

impl MirrorReconnectTarget {
    fn is_pan(&self) -> bool {
        matches!(self, Self::Pan { .. })
    }

    fn endpoint(&self) -> SocketAddr {
        match self {
            Self::Discovery(offer) => offer.endpoint,
            Self::Pan { endpoint, .. } => *endpoint,
        }
    }

    fn hardware(&self) -> &str {
        match self {
            Self::Discovery(offer) => &offer.hardware,
            Self::Pan { hardware, .. } => hardware,
        }
    }

    fn matches_serial(&self, serial: &str) -> bool {
        match self {
            Self::Discovery(offer) => offer.matches_serial(serial),
            Self::Pan { endpoint, .. } => serial.parse::<SocketAddr>().ok() == Some(*endpoint),
        }
    }

    async fn pan_is_still_active(&self) -> bool {
        let Self::Pan { endpoint, .. } = self else { return false };
        connected_pan_interface(*endpoint).await.is_some()
    }

    async fn verify(&self) -> MirrorProbe {
        match self {
            Self::Discovery(_) => self.confirm_identity().await,
            Self::Pan { endpoint, .. } => {
                // Linux can recreate the BNEP interface between attempts.
                // The route must stay on one live PAN during this probe.
                let Some(interface) = connected_pan_interface(*endpoint).await else {
                    return MirrorProbe::Unavailable;
                };
                let identity = self.confirm_identity().await;
                if identity == MirrorProbe::Verified
                    && connected_pan_interface(*endpoint).await.as_deref() != Some(interface.as_str())
                {
                    return MirrorProbe::Unavailable;
                }
                identity
            }
        }
    }

    async fn confirm_identity(&self) -> MirrorProbe {
        match adb_hardware_id(&self.endpoint().to_string()).await {
            Some(hardware) if hardware == self.hardware() => MirrorProbe::Verified,
            Some(_) => MirrorProbe::WrongHardware,
            None => MirrorProbe::Unavailable,
        }
    }

    fn retry_verification(&self, probe: MirrorProbe) -> bool {
        self.is_pan() && probe == MirrorProbe::Unavailable
    }
}

#[derive(Clone)]
struct UnconfirmedMirror {
    route: MirrorReconnectTarget,
    // Only a successful "connected to" reply proves we opened this route.
    disconnect: bool,
    // The ADB server can still open the route after its client is cancelled.
    uncertain_connect: bool,
    // PAN verification and cleanup have their own retry deadline.
    check_after: Option<Instant>,
}

impl UnconfirmedMirror {
    fn must_quarantine(&self, confirmed: bool, disconnected: bool, attached: bool) -> bool {
        !confirmed && (self.uncertain_connect || (!disconnected && (self.disconnect || attached)))
    }
}

impl MirrorReconnectState {
    fn endpoint_attached(&self, endpoint: SocketAddr) -> bool {
        self.attached.iter().any(|serial| serial.parse::<SocketAddr>().ok() == Some(endpoint))
    }

    fn next_pan(&self, now: Instant) -> Option<(&String, SocketAddr)> {
        let eligible = || self.remembered_pan.iter().filter(|(_, pan)| {
            pan.can_attempt(now)
                && !self.endpoint_attached(pan.endpoint)
                && !self.unconfirmed.iter().any(|pending| pending.route.endpoint() == pan.endpoint)
        });
        eligible().find(|(hardware, _)| self.last_pan.as_ref().is_none_or(|last| *hardware > last))
            .or_else(|| eligible().next())
            .map(|(hardware, pan)| (hardware, pan.endpoint))
    }

    fn begin_pan_attempt(&mut self, now: Instant) -> Option<(String, SocketAddr, Instant)> {
        let (hardware, endpoint) = self.next_pan(now)?;
        let hardware = hardware.clone();
        let pan = self.remembered_pan.get_mut(&hardware).expect("candidate has a remembered route");
        let retry_after = pan.begin_attempt(now);
        self.last_pan = Some(hardware.clone());
        Some((hardware, endpoint, retry_after))
    }

    fn knows_pan(&self, hardware: &str, endpoint: SocketAddr) -> bool {
        self.remembered_pan.get(hardware).is_some_and(|pan| pan.endpoint == endpoint)
    }

    fn other_pan(&self, hardware: &str, serial: &str) -> Option<&RememberedPan> {
        self.remembered_pan.get(hardware)
            .filter(|pan| serial.parse::<SocketAddr>().ok() != Some(pan.endpoint))
    }

    fn update_pan_verification(&self, route: &MirrorReconnectTarget, verification: PanVerification) {
        if let MirrorReconnectTarget::Pan { hardware, endpoint } = route {
            if let Some(pan) = self.remembered_pan.get(hardware).filter(|pan| pan.endpoint == *endpoint) {
                pan.verification.send_replace(verification);
            }
        }
    }

    fn is_pan_endpoint(&self, endpoint: SocketAddr) -> bool {
        self.remembered_pan.values().any(|pan| pan.endpoint == endpoint)
            || self.unconfirmed.iter().any(|pending| {
                pending.route.is_pan() && pending.route.endpoint() == endpoint
            })
    }

    fn ready_pending(&self, job: MirrorReconnectJob, now: Instant) -> Option<usize> {
        self.unconfirmed.iter().position(|pending| {
            pending.route.is_pan() == (job == MirrorReconnectJob::Pan)
                && pending.check_after.is_none_or(|after| now >= after)
                && (pending.route.is_pan() || pending.disconnect || !pending.uncertain_connect
                    || self.endpoint_attached(pending.route.endpoint()))
        })
    }

    fn begin_pending_check(&mut self, job: MirrorReconnectJob, now: Instant) -> Option<UnconfirmedMirror> {
        let index = self.ready_pending(job, now)?;
        let pending = &mut self.unconfirmed[index];
        if job == MirrorReconnectJob::Pan {
            pending.check_after = Some(now + MIRROR_SCAN_INTERVAL);
        }
        Some(pending.clone())
    }

    fn finish_pending_check(&mut self, route: &MirrorReconnectTarget, confirmed: bool, disconnected: bool) -> bool {
        let index = self.unconfirmed.iter().position(|pending| pending.route == *route)
            .expect("the route remains reserved throughout verification");
        let mut pending = self.unconfirmed.remove(index).expect("pending reservation exists");
        let attached = self.endpoint_attached(route.endpoint());
        let retry = !confirmed && pending.route.is_pan() && pending.uncertain_connect && !attached
            && self.knows_pan(route.hardware(), route.endpoint());
        if pending.must_quarantine(confirmed, disconnected, attached) {
            pending.disconnect &= !disconnected;
            self.unconfirmed.push_back(pending);
        }
        retry
    }

    fn begin_pending_pan_retry(&mut self, route: &MirrorReconnectTarget, now: Instant) -> bool {
        if self.attached.iter().any(|serial| route.matches_serial(serial)) {
            return false;
        }
        let Some(pan) = self.remembered_pan.get_mut(route.hardware())
            .filter(|pan| pan.endpoint == route.endpoint()) else { return false };
        let Some(pending) = self.unconfirmed.iter_mut().find(|pending| pending.route == *route) else { return false };
        pending.check_after = Some(pan.begin_attempt(now));
        true
    }

    fn reserve(&mut self, route: &MirrorReconnectTarget, check_after: Option<Instant>) -> bool {
        if self.endpoint_attached(route.endpoint())
            || self.unconfirmed.iter().any(|pending| pending.route.endpoint() == route.endpoint())
        {
            return false;
        }
        // Publish before the first connect await, even if connect times out.
        self.unconfirmed.push_back(UnconfirmedMirror {
            route: route.clone(), disconnect: false,
            uncertain_connect: true,
            check_after,
        });
        true
    }

    fn needs_discovery(&self, known_hardware: &HashSet<String>) -> bool {
        known_hardware.iter().any(|hardware| !self.live.contains(hardware))
    }

    fn standby_retry_deferred(&self, offer: &adb_mdns::Offer, now: Instant) -> bool {
        self.usb_standby.get(&offer.hardware)
            .and_then(|usb| usb.retry_after.get(&offer.endpoint))
            .is_some_and(|after| now < *after)
    }

    fn defer_failed_standby(&mut self, route: &MirrorReconnectTarget, usb_transport: Option<u64>,
        probe: MirrorProbe, now: Instant,
    ) {
        let (MirrorReconnectTarget::Discovery(offer), Some(transport_id), MirrorProbe::Unavailable) =
            (route, usb_transport, probe) else { return };
        let Some(usb) = self.usb_standby.get_mut(&offer.hardware)
            .filter(|usb| usb.transport_id == transport_id) else { return };
        usb.retry_after.retain(|_, after| now < *after);
        usb.retry_after.insert(offer.endpoint, now + WLAN_STANDBY_RETRY_INTERVAL);
    }

    fn reserve_discovery(&mut self, offer: adb_mdns::Offer) -> Option<(MirrorReconnectTarget, bool)> {
        self.last_offer = Some(offer.clone());
        if let Some(pending) = self.unconfirmed.iter().find(|pending| pending.route.endpoint() == offer.endpoint) {
            // Retry an absent endpoint under its existing reservation.
            return (pending.uncertain_connect && !pending.disconnect && pending.route.hardware() == offer.hardware
                && !self.endpoint_attached(offer.endpoint))
                .then(|| (pending.route.clone(), true));
        }
        let route = MirrorReconnectTarget::Discovery(offer);
        self.reserve(&route, None).then_some((route, false))
    }
}

impl MirrorReconnect {
    fn observe_usb_transports(&mut self, transport: &str, detected: &[AdbDevice], known_hardware: &HashSet<String>) {
        let mut shared = self.shared.lock().unwrap();
        let previous_count = shared.usb_standby.len();
        shared.usb_standby.retain(|serial, usb| transport == "auto" && detected.iter().any(|device| {
            device.has_usb_path && device.serial == *serial && device.transport_id == Some(usb.transport_id)
        }));
        if shared.usb_standby.len() != previous_count {
            // A previously wired tablet may need its WLAN route now.
            self.last_scan = None;
        }
        if transport == "auto" {
            for device in detected {
                if let Some(transport_id) = device.transport_id
                    .filter(|_| device.has_usb_path && !is_network_serial(&device.serial)
                        && known_hardware.contains(&device.serial))
                {
                    shared.usb_standby.entry(device.serial.clone()).or_insert_with(|| UsbStandby {
                        transport_id, retry_after: HashMap::new(),
                    });
                }
            }
        }
    }

    #[cfg(test)]
    fn quarantines(&self, serial: &str) -> bool {
        self.shared.lock().unwrap().unconfirmed.iter()
            .any(|pending| pending.route.matches_serial(serial))
    }

    fn filter_attached(&self, devices: &mut Vec<String>, attached: &[String]) -> HashMap<String, String> {
        let mut shared = self.shared.lock().unwrap();
        // Publish enumeration and apply quarantine under the same short lock.
        // Either the worker sees this endpoint already attached, or selection
        // sees the reservation made before connect. Neither can miss the other.
        shared.attached = attached.to_vec();
        let mut aliases = HashMap::new();
        devices.retain(|serial| {
            let Some(pending) = shared.unconfirmed.iter()
                .find(|pending| pending.route.matches_serial(serial)) else { return true };
            if serial.parse::<SocketAddr>().is_ok() {
                return false;
            }
            // ADB may auto-connect by service name in parallel. Verify that
            // alias independently, without releasing the numeric reservation.
            aliases.insert(serial.clone(), pending.route.hardware().to_owned());
            true
        });
        aliases
    }

    fn observe_selected(
        &self,
        selected: &[String],
        hardware_ids: &HashMap<String, String>,
        bluetooth_routes: &HashMap<String, bluetooth::AdbLink>,
        mirrors: &HashMap<String, String>,
        live_network: HashSet<String>,
    ) {
        // Network route checks apply where the ADB server opens the TCP connection.
        let local_adb = !adb_endpoint::explicitly_configured();
        let mut shared = self.shared.lock().unwrap();
        shared.live = live_network;
        shared.remembered_pan.retain(|hardware, _| local_adb && mirrors.contains_key(hardware));
        for serial in selected.iter().filter(|serial| is_network_serial(serial)) {
            let Some(hardware) = hardware_ids.get(serial).filter(|id| mirrors.contains_key(*id)) else { continue };
            if local_adb && bluetooth_routes.get(serial).is_some_and(bluetooth::AdbLink::is_pan) {
                let Ok(endpoint) = serial.parse() else { continue };
                shared.remembered_pan.retain(|id, known| known.endpoint != endpoint || id == hardware);
                let pan = shared.remembered_pan.entry(hardware.clone()).or_insert_with(|| RememberedPan::new(endpoint));
                if pan.endpoint != endpoint {
                    *pan = RememberedPan::new(endpoint);
                }
            }
        }
    }

    fn discovery_due(&self, now: Instant) -> bool {
        self.discovery_job.is_none()
            && self.last_scan.is_none_or(|last| now.duration_since(last) >= MIRROR_SCAN_INTERVAL)
    }

    fn start(&mut self, transport: &str, known_hardware: &HashSet<String>) {
        if transport == "usb" {
            return;
        }
        let now = Instant::now();
        let (pan, discovery) = {
            let shared = self.shared.lock().unwrap();
            (shared.next_pan(now).is_some() || shared.ready_pending(MirrorReconnectJob::Pan, now).is_some(),
             shared.ready_pending(MirrorReconnectJob::Discovery, now).is_some() || shared.needs_discovery(known_hardware))
        };
        // A slow PAN connect or cleanup cannot block discovery of a WLAN
        // fallback. Each worker can only act on its own reserved endpoint.
        if pan && self.pan_job.is_none() {
            self.pan_job = Some(self.spawn_job(MirrorReconnectJob::Pan, HashSet::new()));
        }
        if discovery && self.discovery_due(now) {
            self.last_scan = Some(now);
            self.discovery_job = Some(self.spawn_job(MirrorReconnectJob::Discovery, known_hardware.clone()));
        }
    }

    fn spawn_job(&self, job: MirrorReconnectJob, known_hardware: HashSet<String>) -> tokio::task::JoinHandle<()> {
        let shared = Arc::clone(&self.shared);
        tokio::spawn(async move {
            // Per-command ADB timeouts still apply. Cancellation leaves every
            // outstanding reservation in shared quarantine for the next job.
            let reconnect = reconnect_tablets(Arc::clone(&shared), known_hardware, job);
            if tokio::time::timeout(Duration::from_secs(15), reconnect).await.is_err() {
                if job == MirrorReconnectJob::Pan {
                    for pan in shared.lock().unwrap().remembered_pan.values() {
                        if matches!(*pan.verification.borrow(), PanVerification::InProgress(_)) {
                            pan.verification.send_replace(PanVerification::Idle);
                        }
                    }
                }
                warn!(?job, "Tablet reconnect job timed out; unconfirmed connections remain quarantined");
            }
        })
    }

    async fn wait_for_job(&mut self) {
        tokio::select! {
            _ = wait_for_reconnect_job(&mut self.pan_job) => {},
            _ = wait_for_reconnect_job(&mut self.discovery_job) => {},
        }
    }

    async fn forget_server(&mut self) {
        let jobs = [self.pan_job.take(), self.discovery_job.take()];
        for job in jobs.iter().flatten() {
            job.abort();
        }
        for job in jobs.into_iter().flatten() {
            let _ = job.await;
        }
        // Reservations still need verification. A connection opened on
        // the old server no longer authorizes disconnect on the new one.
        let mut shared = self.shared.lock().unwrap();
        shared.usb_standby.clear();
        for pending in &mut shared.unconfirmed {
            pending.disconnect = false;
        }
        for pan in shared.remembered_pan.values() {
            pan.verification.send_replace(PanVerification::Idle);
        }
    }
}

impl Drop for MirrorReconnect {
    fn drop(&mut self) {
        for job in [&self.pan_job, &self.discovery_job].into_iter().flatten() {
            job.abort();
        }
    }
}

async fn wait_for_reconnect_job(slot: &mut Option<tokio::task::JoinHandle<()>>) {
    let Some(job) = slot.as_mut() else { return std::future::pending().await };
    if let Err(error) = job.await {
        warn!(%error, "Tablet reconnect job failed; unconfirmed connections remain quarantined");
    }
    *slot = None;
}

struct WlanFallback<'a> {
    reconnect_state: &'a std::sync::Mutex<MirrorReconnectState>,
    device_events: &'a adb_server::DeviceEvents,
    generation: u64,
    hardware: &'a str,
    serial: &'a str,
    listing_started: Instant,
    deferred: bool,
}

impl WlanFallback<'_> {
    fn pan_updates(&self) -> Option<watch::Receiver<PanVerification>> {
        self.reconnect_state.lock().unwrap().other_pan(self.hardware, self.serial)
            .map(|pan| pan.verification.subscribe())
    }
}

async fn defer_wlan(fallback: &mut Option<&mut WlanFallback<'_>>, wait: bool) -> bool {
    let Some(fallback) = fallback.as_mut() else { return false };
    fallback.deferred = fallback.device_events.generation() != fallback.generation || preferred_pan_ready(
        fallback.reconnect_state, fallback.hardware, fallback.serial, fallback.listing_started, wait,
    ).await || fallback.device_events.generation() != fallback.generation;
    fallback.deferred
}

async fn preferred_pan_ready(
    state: &std::sync::Mutex<MirrorReconnectState>,
    hardware: &str,
    serial: &str,
    listing_started: Instant,
    wait: bool,
) -> bool {
    let verification = state.lock().unwrap().other_pan(hardware, serial)
        .map(|pan| pan.verification.subscribe());
    let Some(mut updates) = verification else { return false };
    let current = *updates.borrow_and_update();
    if wait && matches!(current, PanVerification::InProgress(at) if at.elapsed() <= PAN_VERIFICATION_GRACE) {
        // A live PAN can already be opening its ADB transport when this
        // listing starts. Give it a short chance to confirm its identity.
        return matches!(tokio::time::timeout(PAN_VERIFICATION_GRACE, updates.wait_for(|verification| {
            !matches!(verification, PanVerification::InProgress(_))
        })).await, Ok(Ok(result)) if result.confirmed_since(listing_started));
    }
    current.confirmed_since(listing_started)
}

async fn adb_hardware_id(serial: &str) -> Option<String> {
    let (code, output) = adb_shell_query(serial, &["getprop", "ro.serialno"]).await?;
    let id = output.trim();
    (code == 0 && !id.is_empty()).then(|| id.to_owned())
}

async fn connected_pan_interface(endpoint: SocketAddr) -> Option<String> {
    let interface = bluetooth::active_interface(endpoint).await?;
    bluetooth::link_is_up(&interface).await.then_some(interface)
}

async fn disconnect_unconfirmed_mirror(route: &MirrorReconnectTarget) -> bool {
    let endpoint = route.endpoint().to_string();
    adb_output(adb_server::command().args(["disconnect", &endpoint]))
        .await.is_ok_and(|out| out.status.success() && out.stderr.is_empty())
}

/// Recover a wireless route for a known tablet through the existing ADB server.
async fn reconnect_tablets(
    state: Arc<std::sync::Mutex<MirrorReconnectState>>,
    known_hardware: HashSet<String>,
    job: MirrorReconnectJob,
) {
    // Keep outstanding verification and cleanup quarantined across ADB awaits.
    let pending = state.lock().unwrap().begin_pending_check(job, Instant::now());
    if let Some(pending) = pending {
        if resolve_unconfirmed_mirror(&state, pending).await && job == MirrorReconnectJob::Pan {
            return;
        }
    }
    match job {
        MirrorReconnectJob::Pan => reconnect_pan(&state).await,
        MirrorReconnectJob::Discovery => reconnect_discovered_tablet(&state, &known_hardware).await,
    }
}

async fn resolve_unconfirmed_mirror(state: &std::sync::Mutex<MirrorReconnectState>, pending: UnconfirmedMirror) -> bool {
    if pending.disconnect {
        state.lock().unwrap().update_pan_verification(&pending.route, PanVerification::InProgress(Instant::now()));
    }
    let confirmed = pending.route.verify().await == MirrorProbe::Verified;
    if !confirmed {
        state.lock().unwrap().update_pan_verification(&pending.route, PanVerification::Idle);
    }
    let disconnected = !confirmed && pending.disconnect
        && disconnect_unconfirmed_mirror(&pending.route).await;
    let retry_pan = {
        let mut state = state.lock().unwrap();
        if confirmed {
            state.update_pan_verification(&pending.route, PanVerification::Confirmed(Instant::now()));
        }
        state.finish_pending_check(&pending.route, confirmed, disconnected)
    };
    if confirmed {
        info!(hardware = %pending.route.hardware(), endpoint = %pending.route.endpoint(),
            "Verified wireless ADB route for known tablet");
        return true;
    }
    if retry_pan && pending.route.pan_is_still_active().await {
        let retry_ready = state.lock().unwrap().begin_pending_pan_retry(&pending.route, Instant::now());
        if retry_ready {
            connect_reserved_mirror(state, pending.route, true, None).await;
        }
    }
    false
}

async fn reconnect_pan(state: &std::sync::Mutex<MirrorReconnectState>) {
    let attempt = state.lock().unwrap().begin_pan_attempt(Instant::now());
    let Some((hardware, endpoint, retry_after)) = attempt else { return };
    if connected_pan_interface(endpoint).await.is_none() {
        return;
    }
    let reserved = {
        let mut shared = state.lock().unwrap();
        let known = shared.knows_pan(&hardware, endpoint);
        let route = MirrorReconnectTarget::Pan { hardware, endpoint };
        (known && shared.reserve(&route, Some(retry_after))).then_some(route)
    };
    if let Some(route) = reserved {
        connect_reserved_mirror(state, route, false, None).await;
    }
}

async fn reconnect_discovered_tablet(
    state: &std::sync::Mutex<MirrorReconnectState>,
    known_hardware: &HashSet<String>,
) {
    if !state.lock().unwrap().needs_discovery(known_hardware) {
        return;
    }
    let Ok(out) = adb_output(adb_server::command().args(["mdns", "services"])).await else { return };
    if !out.status.success() {
        return;
    }
    let mut offers = adb_mdns::offers(&String::from_utf8_lossy(&out.stdout), known_hardware);
    let (route, retry_uncertain, usb_transport) = {
        let mut shared = state.lock().unwrap();
        // Known PAN addresses must use the PAN route checks and retry interval.
        // A different WLAN address for the same hardware remains eligible.
        let now = Instant::now();
        offers.retain(|offer| !shared.is_pan_endpoint(offer.endpoint)
            && !shared.standby_retry_deferred(offer, now));
        let quarantined: Vec<_> = shared.unconfirmed.iter().filter_map(|pending| {
            match &pending.route {
                MirrorReconnectTarget::Discovery(offer) if pending.disconnect || !pending.uncertain_connect => Some(offer.clone()),
                _ => None,
            }
        }).collect();
        let Some(offer) = adb_mdns::next_offer(&offers, &shared.attached, &shared.live, &quarantined,
            shared.last_offer.as_ref()).cloned() else { return };
        let usb_transport = shared.usb_standby.get(&offer.hardware).map(|usb| usb.transport_id);
        let Some((route, retry_uncertain)) = shared.reserve_discovery(offer) else { return };
        (route, retry_uncertain, usb_transport)
    };
    connect_reserved_mirror(state, route, retry_uncertain, usb_transport).await;
}

async fn connect_reserved_mirror(
    state: &std::sync::Mutex<MirrorReconnectState>,
    route: MirrorReconnectTarget,
    retry_uncertain: bool,
    usb_transport: Option<u64>,
) {
    let endpoint = route.endpoint().to_string();
    if route.is_pan() {
        // Both PAN callers checked the route and carrier before reserving it.
        state.lock().unwrap().update_pan_verification(&route, PanVerification::InProgress(Instant::now()));
    }
    let connected = adb_output(adb_server::command().args(["connect", &endpoint])).await;
    let disconnect = connected.as_ref().is_ok_and(|out| out.status.success()
        && out.stderr.is_empty()
        && String::from_utf8_lossy(&out.stdout).trim() == format!("connected to {endpoint}"));
    {
        let mut shared = state.lock().unwrap();
        let pending = shared.unconfirmed.iter_mut().find(|pending| pending.route == route)
            .expect("automatic connection remains quarantined");
        pending.disconnect = disconnect;
        // A confirmed new connection cannot settle an older timed-out ADB
        // command. Keep the reservation if we have to close the new one.
        if route.is_pan() || !retry_uncertain {
            pending.uncertain_connect &= !disconnect && (retry_uncertain || connected.is_err());
        }
        let verification = if disconnect { PanVerification::InProgress(Instant::now()) } else { PanVerification::Idle };
        shared.update_pan_verification(&route, verification);
    }
    let probe = verify_connected_mirror(state, &route, disconnect, || route.verify()).await;
    if probe == MirrorProbe::Verified {
        {
            let mut state = state.lock().unwrap();
            state.update_pan_verification(&route, PanVerification::Confirmed(Instant::now()));
            state.unconfirmed.retain(|pending| pending.route != route);
        }
        info!(hardware = %route.hardware(), %endpoint, "Verified wireless ADB route for known tablet");
        // The next ordinary poll rechecks identity, transport and app state,
        // then uses the existing forwarding and token-delivery path.
    } else {
        {
            let mut shared = state.lock().unwrap();
            shared.update_pan_verification(&route, PanVerification::Idle);
            shared.defer_failed_standby(&route, usb_transport, probe, Instant::now());
        }
        warn!(hardware = %route.hardware(), %endpoint, reason = ?probe, adb_connect_acknowledged = disconnect,
            "Wireless ADB route not verified; excluding automatic connection");
        if disconnect && !route.retry_verification(probe) && disconnect_unconfirmed_mirror(&route).await {
            state.lock().unwrap().finish_pending_check(&route, false, true);
        }
    }
}

async fn verify_connected_mirror<F: std::future::Future<Output = MirrorProbe>>(
    state: &std::sync::Mutex<MirrorReconnectState>, route: &MirrorReconnectTarget,
    acknowledged: bool, mut verify: impl FnMut() -> F,
) -> MirrorProbe {
    // A timed-out client can still have opened a transport. Always verify
    // once, but only a positively acknowledged PAN connect can settle early.
    let mut probe = verify().await;
    if acknowledged && route.retry_verification(probe) {
        probe = verify().await;
        if route.retry_verification(probe) {
            // Keep the reservation and its deadline. WLAN can proceed while
            // this new transport finishes initializing.
            state.lock().unwrap().update_pan_verification(route, PanVerification::Idle);
            tokio::time::sleep(PAN_TRANSPORT_SETTLE).await;
            // Only a successful delayed check changes the decision. A
            // negative result must not close a transport by its old alias.
            if verify().await == MirrorProbe::Verified {
                probe = MirrorProbe::Verified;
            }
        }
    }
    probe
}

/// Narrow adb's list to the devices to drive: honour `adb_transport`, then
/// keep one entry per physical tablet.
///
/// A tablet with `adb tcpip` running shows up twice, as its USB serial and as
/// `ip:port`. With `max_tablets` above 1 the second entry used to be taken for
/// another tablet and got a pipeline of its own: two helpers on one device,
/// one display never fed, a black screen (#31). `ro.serialno` is the same on
/// both links, so a network entry whose hardware serial is already listed is
/// dropped. The list arrives USB first, so USB wins in `auto`.
async fn select_devices(
    devices: Vec<String>,
    transport: &str,
    hardware_ids: &mut std::collections::HashMap<String, String>,
    bluetooth_routes: &mut std::collections::HashMap<String, bluetooth::AdbLink>,
    mirror_sources: &std::collections::HashMap<String, String>,
    discovery_aliases: &HashMap<String, String>,
) -> (Vec<String>, HashSet<String>) {
    let mut devices = filter_by_transport(devices, transport);
    let probes = devices.iter()
        .filter(|d| is_network_serial(d) && !is_fake_serial(d) && !hardware_ids.contains_key(*d))
        .map(|serial| async move {
            Some((serial.clone(), adb_hardware_id(serial).await?))
        });
    // Check each numeric ADB endpoint once per connection, alongside the
    // hardware ID probe. ADB may also auto-connect the same tablet over Wi-Fi.
    bluetooth_routes.retain(|serial, _| devices.contains(serial));
    let route_probes = devices.iter()
        .filter(|serial| !bluetooth_routes.contains_key(*serial))
        .filter_map(|serial| {
            let endpoint = serial.parse::<std::net::SocketAddr>().ok()?;
            Some(async move { (serial.clone(), bluetooth::classify_adb_link(endpoint).await) })
        });
    let (probed_ids, routes) = tokio::join!(
        futures_util::future::join_all(probes),
        futures_util::future::join_all(route_probes),
    );
    bluetooth_routes.extend(routes);
    hardware_ids.extend(probed_ids.into_iter().flatten());
    devices.retain(|serial| discovery_aliases.get(serial)
        .is_none_or(|expected| hardware_ids.get(serial) == Some(expected)));
    hardware_ids.retain(|k, _| devices.contains(k));
    let pan_links = bluetooth_routes.iter().filter_map(|(serial, interface)| {
        let interface = interface.pan_interface()?;
        Some(async move { (serial.as_str(), bluetooth::link_is_up(interface).await) })
    });
    for (serial, up) in futures_util::future::join_all(pan_links).await {
        if !up {
            devices.retain(|candidate| candidate != serial);
        }
    }
    prefer_configured_mirrors(&mut devices, hardware_ids, mirror_sources);
    // A verified standby connection remains reachable even if USB wins the
    // display selection. Avoid another discovery attempt for that tablet.
    let live_network = devices.iter().filter(|serial| is_network_serial(serial))
        .filter_map(|serial| hardware_ids.get(serial).cloned()).collect();
    let local_mirror_sources = (!adb_endpoint::explicitly_configured()).then_some(mirror_sources);
    (dedupe_by_hardware(devices, hardware_ids, bluetooth_routes, local_mirror_sources), live_network)
}

fn prefer_configured_mirrors(
    devices: &mut Vec<String>,
    hardware_ids: &std::collections::HashMap<String, String>,
    mirror_sources: &std::collections::HashMap<String, String>,
) {
    // Neither a network address nor its ADB transport ID identifies the
    // physical tablet. Wait for a hardware ID before assigning or writing.
    devices.retain(|serial| !is_network_serial(serial) || is_fake_serial(serial) || hardware_ids.contains_key(serial));
    if !mirror_sources.is_empty() {
        // A configured mirror stays a mirror if its USB cable is also present.
        devices.sort_by_key(|serial| !hardware_ids.get(serial)
            .is_some_and(|id| mirror_sources.contains_key(id)));
    }
}

fn filter_by_transport(devices: Vec<String>, transport: &str) -> Vec<String> {
    devices
        .into_iter()
        .filter(|d| match transport {
            "usb" => !is_network_serial(d),
            "wifi" => is_network_serial(d),
            _ => true,
        })
        .collect()
}

fn hardware_id<'a>(serial: &'a str, ids: &'a std::collections::HashMap<String, String>) -> &'a str {
    ids.get(serial).map_or(serial, String::as_str)
}

fn network_owner_changed(serial: &str, owner: &str, ids: &HashMap<String, String>) -> bool {
    ids.get(serial).is_some_and(|observed| observed != owner)
}

/// Keep one entry per physical tablet. USB already comes first. Prefer
/// verified PAN among network endpoints. A local mirror can also rebind to
/// a confirmed WLAN/Ethernet route in place of its unclassified ADB alias.
fn dedupe_by_hardware(
    devices: Vec<String>,
    hardware_ids: &std::collections::HashMap<String, String>,
    bluetooth_routes: &std::collections::HashMap<String, bluetooth::AdbLink>,
    local_mirror_sources: Option<&HashMap<String, String>>,
) -> Vec<String> {
    let network_priority = |serial: &str, prefer_non_pan: bool| match bluetooth_routes.get(serial) {
        Some(bluetooth::AdbLink::Pan(_)) => 2,
        Some(bluetooth::AdbLink::NonPan) if prefer_non_pan => 1,
        _ => 0,
    };
    let mut indices = std::collections::HashMap::new();
    let mut selected: Vec<String> = Vec::new();
    for serial in devices {
        let id = hardware_id(&serial, hardware_ids).to_owned();
        let prefer_non_pan = local_mirror_sources.is_some_and(|mirrors| mirrors.contains_key(&id));
        let index = *indices.entry(id).or_insert(selected.len());
        if index == selected.len() {
            selected.push(serial);
        } else if is_network_serial(&selected[index])
            && network_priority(&serial, prefer_non_pan) > network_priority(&selected[index], prefer_non_pan)
        {
            selected[index] = serial;
        }
    }
    selected
}

struct AdbDevice {
    serial: String,
    transport_id: Option<u64>,
    has_usb_path: bool,
    usb_path: Option<String>,
}

fn ready_adb_device(line: &str) -> Option<AdbDevice> {
    let mut tail = line.trim_end();
    let mut transport_id = None;
    let mut has_usb_path = false;
    let mut usb_path = None;
    loop {
        let (prefix, field) = tail.rsplit_once(char::is_whitespace)?;
        if field == "device" {
            let serial = prefix.trim();
            // ADB's mDNS backend adds " (2)" to duplicate instances.
            // Keep the entire name for the authenticated transport selector.
            if serial.is_empty() || (serial.contains(char::is_whitespace)
                && !(serial.starts_with("adb-") && serial.ends_with("._adb-tls-connect._tcp")))
            {
                return None;
            }
            return Some(AdbDevice { serial: serial.to_owned(), transport_id, has_usb_path, usb_path });
        }
        let (name, value) = field.split_once(':')?;
        if name.is_empty() || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b)) {
            return None;
        }
        if name == "transport_id" {
            transport_id = value.parse().ok();
        } else if name == "usb" && !value.is_empty() {
            // Ambiguous paths retain the existing transport classification
            // but must never become proof of physical USB slot presence.
            usb_path = (!has_usb_path).then(|| value.to_owned());
            has_usb_path = true;
        }
        tail = prefix.trim_end();
    }
}

#[derive(Default)]
struct AdbListing {
    ready: Vec<AdbDevice>,
    denied_usb: HashSet<String>,
}

/// Every device in state "device", USB entries first, plus explicit USB denials.
async fn adb_devices(events: Option<&mut adb_server::DeviceEvents>) -> Option<AdbListing> {
    let rows = if adb_server::managed_default() {
        adb_server::device_listing().await.ok()?
    } else {
        let out = adb_output(adb_server::command().args(["devices", "-l"])).await.ok()?;
        if !out.status.success() {
            return None;
        }
        out.stdout
    };
    let mut listing = AdbListing::default();
    for row in String::from_utf8_lossy(&rows).lines() {
        if let Some(device) = ready_adb_device(row) {
            listing.ready.push(device);
        } else if let Some(serial) = usb_slot_presence::denied_usb_serial(row) {
            listing.denied_usb.insert(serial.to_owned());
        }
    }
    listing.ready.sort_by_key(|device| transport_of(&device.serial) != Transport::Usb);
    if let Some(events) = events {
        events.record_listing(rows);
    }
    Some(listing)
}

#[allow(dead_code)]
async fn adb_device_serial() -> Option<String> {
    let out = adb_server::command()
        .arg("devices")
        .output()
        .await
        .ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let ready: Vec<_> = text
        .lines()
        .filter_map(ready_adb_device)
        .collect();

    ready
        .iter()
        .find(|device| transport_of(&device.serial) == Transport::Usb)
        .or_else(|| ready.first())
        .map(|device| device.serial.clone())
}

fn reverse_ports(video_port: u16, input_port: u16) -> [(u16, u16); 2] {
    // Android always connects to these device-side ports; only the host
    // listeners change between tablet sessions (or with configured ports).
    [(8890, video_port), (8891, input_port)]
}

fn adb_reverse_command(serial: &str, device_port: u16, host_port: u16) -> tokio::process::Command {
    let remote = format!("tcp:{device_port}");
    let local = format!("tcp:{host_port}");
    let mut command = adb_server::command();
    command.args(["-s", serial, "reverse", &remote, &local]);
    command
}

/// Whether `adb reverse --list` shows the tablet's fixed ports 8890 and 8891
/// pointing at this session's listeners.
fn reverse_present(list: &str, video_port: u16, input_port: u16) -> bool {
    reverse_ports(video_port, input_port)
        .into_iter().all(|(device, host)| reverse_maps(list, device, host))
}

fn reverse_maps(list: &str, device: u16, host: u16) -> bool {
    let remote = format!("tcp:{device}");
    let local = format!("tcp:{host}");
    list.lines().any(|line| {
        let mut fields = line.split_whitespace().rev();
        fields.next() == Some(local.as_str())
            && fields.next() == Some(remote.as_str())
            && fields.next().is_some()
    })
}

async fn adb_reverse_list(serial: &str, transport_id: Option<u64>) -> Option<String> {
    if let Some(id) = transport_id.filter(|_| adb_server::managed_default()) {
        // A detached or replaced transport is unknown. Only a server that
        // lacks the selector may fall back to the older CLI path.
        if let Some(list) = adb_server::reverse_listing(serial, id).await.ok()? {
            return Some(list);
        }
    }
    let out = adb_output(adb_server::command()
        .args(["-s", serial, "reverse", "--list"])).await.ok()?;
    out.status.success().then(|| String::from_utf8_lossy(&out.stdout).into_owned())
}

/// A device that stays attached after its session ends must lose only our old
/// forwards before those listener ports can be assigned to another tablet.
async fn release_forwarding(serial: &str, transport_id: Option<u64>, video_port: u16, input_port: u16) -> bool {
    let Some(list) = adb_reverse_list(serial, transport_id).await else { return false };
    for (device_port, host_port) in reverse_ports(video_port, input_port) {
        if !reverse_maps(&list, device_port, host_port) {
            continue;
        }
        if !adb_output(adb_server::command()
            .args(["-s", serial, "reverse", "--remove", &format!("tcp:{device_port}")]))
            .await.is_ok_and(|out| out.status.success())
        {
            return false;
        }
    }
    true
}

/// Reclaim only complete pairs targeting a slot of this daemon. Leave other
/// users of adb reverse, including a different configured port range, alone.
async fn release_stale_forwarding(serial: &str, transport_id: Option<u64>, video_port: u16, input_port: u16, slots: u32) {
    let Some(list) = adb_reverse_list(serial, transport_id).await else { return };
    for slot in 0..slots {
        // capacity() has already checked that both ports fit in u16.
        let offset = (slot * 2) as u16;
        let (video, input) = (video_port + offset, input_port + offset);
        if reverse_present(&list, video, input) {
            if release_forwarding(serial, transport_id, video, input).await {
                info!("Removed stale UScreen ADB forwarding on {}", serial);
            }
            break;
        }
    }
}

/// Set the port forwards up again when they have disappeared from a tablet
/// that is still attached. Does nothing when adb cannot answer.
async fn restore_forwarding(serial: &str, transport_id: Option<u64>, video_port: u16, input_port: u16) {
    let Some(list) = adb_reverse_list(serial, transport_id).await else { return };
    if reverse_present(&list, video_port, input_port) {
        return;
    }
    match setup_adb_forwarding(serial, video_port, input_port, &list).await {
        Ok(_) => info!(
            "ADB port forwarding on {} was gone (adb server restarted?) — set up again",
            serial
        ),
        Err(e) => warn!("ADB forwarding could not be restored on {}: {}", serial, e),
    }
}

async fn setup_adb_forwarding(serial: &str, video_port: u16, input_port: u16, existing: &str) -> Result<()> {
    for (device, host) in reverse_ports(video_port, input_port) {
        if reverse_maps(existing, device, host) {
            continue;
        }
        set_adb_reverse(serial, device, host, ADB_COMMAND_TIMEOUT).await?;
    }
    Ok(())
}

async fn setup_cold_mirror_forwarding(serial: &str, transport_id: Option<u64>,
    video_port: u16, input_port: u16, on_pan: bool) -> Result<()> {
    if let Some(id) = transport_id.filter(|_| on_pan && adb_server::managed_default()) {
        if adb_server::rebind_reverse_pair(serial, id, reverse_ports(video_port, input_port)).await? {
            return Ok(());
        }
    }
    setup_adb_forwarding(serial, video_port, input_port, "").await
}

async fn set_adb_reverse(serial: &str, device: u16, host: u16, timeout: Duration) -> Result<()> {
    let result = adb_output_with_timeout(&mut adb_reverse_command(serial, device, host), timeout).await?;
    anyhow::ensure!(result.status.success(), "adb reverse failed: {}", String::from_utf8_lossy(&result.stderr).trim());
    Ok(())
}

async fn stop_daemon() -> Result<()> {
    use std::io::Error;
    use tokio::io::{unix::AsyncFd, Interest};

    let mut exiting = Vec::new();
    for pid in daemon_pids() {
        let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0u32) };
        if fd < 0 {
            let error = Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                continue;
            }
            return Err(error).with_context(|| format!("Cannot open uscreen process {pid}"));
        }
        // Recheck after opening the descriptor. The process found during
        // discovery may have exited and its PID may already have been reused.
        let fd = unsafe { OwnedFd::from_raw_fd(fd as libc::c_int) };
        if !is_daemon(pid) || !same_daemon_home(pid) {
            continue;
        }
        let fd = AsyncFd::with_interest(fd, Interest::READABLE)?;
        let sent = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                fd.get_ref().as_raw_fd(),
                libc::SIGTERM,
                std::ptr::null::<libc::siginfo_t>(),
                0u32,
            )
        };
        if sent < 0 {
            let error = Error::last_os_error();
            if error.raw_os_error() == Some(libc::ESRCH) {
                continue;
            }
            return Err(error).with_context(|| format!("Cannot stop uscreen process {pid}"));
        }
        exiting.push((pid, fd));
    }

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    for (pid, fd) in exiting {
        let _ready = tokio::time::timeout_at(deadline, fd.readable())
            .await
            .with_context(|| format!("uscreen process {pid} did not exit within 15 seconds"))??;
        info!("uscreen daemon stopped (PID: {pid})");
    }
    Ok(())
}

async fn show_status() -> Result<()> {
    let pids = daemon_pids();
    if pids.is_empty() {
        println!("uscreen is not running");
    } else {
        let pids = pids.iter().map(u32::to_string).collect::<Vec<_>>().join(" ");
        println!("uscreen is running (PID: {pids})");
    }
    Ok(())
}

async fn list_displays() -> Result<()> {
    println!("=== Available displays ===");
    if let Ok(out) = tokio::process::Command::new("kscreen-doctor")
        .args(["-o"])
        .output()
        .await
    {
        println!("{}", String::from_utf8_lossy(&out.stdout));
    }

    if let Ok(out) = tokio::process::Command::new("wpctl")
        .args(["status"])
        .output()
        .await
    {
        println!("--- PipeWire ---");
        println!("{}", String::from_utf8_lossy(&out.stdout));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) async fn exercise_extra_session_custody(config: capture::CaptureConfig) -> Result<()> {
        enum Exit { Detach, CancelDrain, DropOwner }

        for exit in [Exit::Detach, Exit::CancelDrain, Exit::DropOwner] {
            let listeners = DirectListeners::bind(0, 0).await?;
            let video = listeners.video.local_addr()?.port();
            let input = listeners.input.local_addr()?.port();
            let options = daemon_handover::ServerOptions {
                video_port: Some(video - 2), input_port: Some(input - 2), pen_only: false,
            };
            let settings = options.resolve(&config::FileConfig::default(), 2);
            let (_daemon_stop, shutdown_rx) = watch::channel(false);
            let template = ExtraSessionTemplate {
                slot_count: 2, server_options: options, server_settings: settings,
                assigned_tablets: watch::channel(vec![1]).0, evdi_cards: vec![108, 109],
                input_slots: (0..2).map(input::InputDeviceSlot::new).collect(),
                camera_sync_routes: (0..2).map(|_| watch::channel(None).0).collect(),
                primary_speaker_route: watch::Sender::new(SpeakerRoute::Unspecified),
                admission: admission::Admission::default(), pointer_handoff: false,
                mirror_sources: HashMap::new(), mirror_controls: HashMap::new(), mirror_wake: Arc::default(),
                primary_card: watch::channel(None).1, mirrors: stream::MirrorViewers::default(),
                preview_video_port: None, high_quality_preview: false, cli_rates: CliRates::default(),
                cap_template: config.clone(), video_port: video - 2, input_port: input - 2,
                codec: "h264".to_owned(), token: Some("a".repeat(64)), media_token: None,
                app_package: "com.uscreen".to_owned(), mode_tx: watch::channel(false).0, shutdown_rx,
            };
            let admitted = template.admission.enter().await.context("The fixture slot was not admitted")?;
            let mut prepared = prepare_extra_session(&template, 1, "fixture", None)
                .context("The fixture slot could not be prepared")?;
            let (_present, display) = watch::channel(true);
            let lease = prepared.capture.stage_role_capture(
                template.shutdown_rx.clone(), display, prepared.settings.subscribe(),
            ).await?;
            let owner = lease.current()?;
            let width = prepared.settings.borrow().width;
            prepared.settings.send_modify(|settings| settings.width += 16);
            assert!(prepared.capture.staged_role_capture(&prepared.settings.borrow()).is_err());
            prepared.settings.send_modify(|settings| settings.width = width);
            let credentials = RoleBackendCredentials { hardware: "fixture".into(), video: "b".repeat(64),
                input: "c".repeat(64), media: "d".repeat(64) };
            let session = prepared.start_staged(listeners, credentials, &admitted)?;
            assert_eq!(lease.current()?, owner);
            assert_eq!((*session.card.borrow(), session.video_port, session.input_port), (Some(109), video, input));
            let backend = session.role_backend.as_ref().context("No staged role backend")?;
            assert_ne!(Some(backend.credentials.video.as_str()), template.token.as_deref());
            assert_ne!(Some(backend.credentials.input.as_str()), template.token.as_deref());
            assert_eq!(backend.targets.video_port(), video);

            drop(admitted);
            // This child runs on the current thread. Pause before yielding to
            // the new input task so the real server never touches uinput.
            let mut pausing = std::pin::pin!(template.admission.pause());
            let std::task::Poll::Ready(_paused) = futures_util::poll!(&mut pausing) else {
                drop(session);
                anyhow::bail!("Could not pause the slot before input startup");
            };
            assert!(DirectListeners::bind(video, input).await.is_err());
            match exit {
                Exit::Detach => tokio::time::timeout(Duration::from_secs(2), session.stop()).await
                    .context("Slot detach waited for permission to initialize input")?,
                Exit::CancelDrain => {
                    let mut stopping = Box::pin(session.stop());
                    assert!(futures_util::poll!(&mut stopping).is_pending());
                    drop(stopping);
                }
                Exit::DropOwner => drop(session),
            }
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if lease.current().is_err() && DirectListeners::bind(video, input).await.is_ok() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }).await.context("The slot still owned its helper or paired listeners after stopping")?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn pending_mirror_selection_interrupts_a_slow_app_scan() {
        let wake = tokio::sync::Notify::new();
        let pending_selection = std::cell::Cell::new(false);
        let (send, slow_scan) = tokio::sync::oneshot::channel::<()>();
        let first = app_scan_or_live_change(
            &wake, || pending_selection.get(), std::future::pending(), slow_scan, false,
        );
        tokio::pin!(first);
        assert!(futures_util::poll!(&mut first).is_pending());

        wake.notify_one();
        assert!(futures_util::poll!(&mut first).is_pending(), "an unrelated wake cannot defer the scan");

        pending_selection.set(true);
        wake.notify_one();
        assert!(matches!(futures_util::poll!(&mut first), std::task::Poll::Ready(None)));
        assert!(send.send(()).is_err(), "abandoned app queries must be cancelled");
    }

    #[tokio::test]
    async fn app_scan_keeps_results_when_no_mirror_can_switch() {
        let wake = tokio::sync::Notify::new();
        wake.notify_one();
        assert_eq!(app_scan_or_live_change(&wake, || false, std::future::pending(), async { 7 }, false).await, Some(7));
        assert_eq!(app_scan_or_live_change(&wake, || true, std::future::pending(), async { 7 }, false).await, None);
    }

    #[tokio::test]
    async fn standby_change_interrupts_a_slow_app_scan() {
        let wake = tokio::sync::Notify::new();
        let (power, mut observed) = watch::channel(false);
        let (send, slow_scan) = tokio::sync::oneshot::channel::<()>();
        let standby_changed = async { observed.changed().await.unwrap() };
        let result = app_scan_or_live_change(&wake, || false, standby_changed, slow_scan, false);
        tokio::pin!(result);
        assert!(futures_util::poll!(&mut result).is_pending());

        power.send_replace(true);
        assert!(matches!(futures_util::poll!(&mut result), std::task::Poll::Ready(None)),
            "standby was held behind a pending app query");
        assert!(send.send(()).is_err(), "abandoned app queries must be cancelled");
    }

    #[tokio::test]
    async fn pending_standby_takes_precedence_over_a_new_app_scan() {
        let wake = tokio::sync::Notify::new();
        let started = std::cell::Cell::new(false);
        let scan = async {
            started.set(true);
        };
        let result = app_scan_or_live_change(&wake, || false, std::future::ready(()), scan, false).await;
        assert!(result.is_none(), "standby did not take precedence over a fresh app scan");
        assert!(!started.get());
    }

    #[tokio::test(start_paused = true)]
    async fn first_app_probe_yields_for_assigned_tablets_and_runs_on_the_next_pass() {
        let wake = tokio::sync::Notify::new();
        let started_at = tokio::time::Instant::now();
        let known = "assigned-probe-fixture";
        let new = "new-probe-fixture";
        let devices = vec![known.to_owned(), new.to_owned()];
        let mut states = HashMap::from([(known.to_owned(), Some(true))]);
        let query = || async {
            tokio::time::sleep(Duration::from_millis(1100)).await;
            (new.to_owned(), Some(true))
        };
        let change = tokio::time::sleep(Duration::from_millis(15));
        let result = app_scan_or_live_change(&wake, || false, change, query(), false).await;
        assert_eq!(result, None);
        assert_eq!(started_at.elapsed(), Duration::from_millis(15));
        assert_eq!(eligible_tablets(devices.clone(), &states, |serial| serial == known), [known]);

        let result = app_scan_or_live_change(&wake, || true, std::future::ready(()), query(), true).await;
        let (serial, observed) = result.expect("the deferred probe must complete despite another event");
        assert_eq!(started_at.elapsed(), Duration::from_millis(1115));
        states.insert(serial, observed);
        assert_eq!(eligible_tablets(devices, &states, |serial| serial == known), [known, new]);
    }

    #[test]
    fn mirror_reconnect_is_disabled_for_usb_and_throttled_from_the_first_scan() {
        let mut state = MirrorReconnect::default();
        let now = Instant::now();
        state.start("usb", &["PAD".into()].into());
        assert!(state.pan_job.is_none() && state.discovery_job.is_none());
        assert!(state.last_scan.is_none());
        assert!(state.discovery_due(now));
        state.last_scan = Some(now);
        assert!(!state.discovery_due(now + Duration::from_secs(9)));
        assert!(state.discovery_due(now + MIRROR_SCAN_INTERVAL));
    }

    #[test]
    fn reconnect_workers_finish_only_their_own_reservations() {
        let pan = MirrorReconnectTarget::Pan {
            hardware: "PAD".into(), endpoint: "192.0.2.1:1234".parse().unwrap(),
        };
        let discovery = MirrorReconnectTarget::Discovery(adb_mdns::Offer {
            hardware: "PAD".into(), service: "adb-PAD-token".into(),
            endpoint: "192.0.2.2:1234".parse().unwrap(),
        });
        let mut state = MirrorReconnectState::default();
        let now = Instant::now();
        assert!(state.reserve(&pan, None));
        assert!(state.reserve(&discovery, None));
        state.attached.push(discovery.endpoint().to_string());
        let pan_probe = state.begin_pending_check(MirrorReconnectJob::Pan, now).unwrap();
        let wifi_probe = state.begin_pending_check(MirrorReconnectJob::Discovery, now).unwrap();
        assert!(pan_probe.route == pan && wifi_probe.route == discovery);
        assert!(!state.finish_pending_check(&wifi_probe.route, true, false));
        assert_eq!(state.unconfirmed.len(), 1);
        assert!(state.unconfirmed[0].route == pan);
        assert_eq!(state.unconfirmed[0].check_after, Some(now + MIRROR_SCAN_INTERVAL));
        assert!(!state.finish_pending_check(&pan_probe.route, true, false));
        assert!(state.unconfirmed.is_empty());
    }

    #[tokio::test]
    async fn wlan_fallback_is_verified_while_pan_cleanup_is_still_waiting() {
        const FIXTURE: &str = "USCREEN_PARALLEL_RECONNECT_FIXTURE";
        let Some(dir) = std::env::var_os(FIXTURE) else {
            use std::os::unix::fs::PermissionsExt;
            let dir = tempfile::tempdir().unwrap();
            for (name, script) in [
                ("ip", "#!/bin/sh\nprintf '%s\\n' '[{\"dev\":\"lo\"}]'\n"),
                ("adb", r#"#!/bin/sh
set -eu
cd "$USCREEN_PARALLEL_RECONNECT_FIXTURE"
case "$*" in
    'disconnect 192.0.2.1:1234')
        touch pan-waiting
        while test ! -f release-pan; do sleep 0.02; done
        touch pan-finished ;;
    'mdns services')
        while test ! -f pan-waiting; do sleep 0.02; done
        printf '%s\n' 'adb-PAD-token _adb-tls-connect._tcp 192.0.2.2:1234' ;;
    'connect 192.0.2.2:1234')
        printf '%s\n' 'connected to 192.0.2.2:1234' ;;
    '-s 192.0.2.2:1234 shell getprop ro.serialno')
        touch wlan-identity
        printf '%s\n' 'PAD' ;;
    *) exit 1 ;;
esac
"#),
            ] {
                let path = dir.path().join(name);
                std::fs::write(&path, script).unwrap();
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
            }
            let path = std::env::join_paths(std::iter::once(dir.path().to_owned())
                .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap()))).unwrap();
            let test = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "tests::wlan_fallback_is_verified_while_pan_cleanup_is_still_waiting", "--nocapture"])
                .env(FIXTURE, dir.path()).env("PATH", path)
                .env_remove("USCREEN_MANAGE_ADB").output().unwrap();
            assert!(test.status.success(), "{}{}", String::from_utf8_lossy(&test.stdout),
                String::from_utf8_lossy(&test.stderr));
            print!("{}", String::from_utf8_lossy(&test.stdout));
            return;
        };

        let dir = std::path::PathBuf::from(dir);
        let mut reconnect = MirrorReconnect::default();
        reconnect.shared.lock().unwrap().unconfirmed.push_back(UnconfirmedMirror {
            route: MirrorReconnectTarget::Pan {
                hardware: "PAD".into(), endpoint: "192.0.2.1:1234".parse().unwrap(),
            },
            disconnect: true,
            uncertain_connect: false,
            check_after: None,
        });
        let known_hardware = ["PAD".into()].into();
        let start = Instant::now();
        reconnect.start("auto", &known_hardware);
        tokio::time::timeout(Duration::from_secs(3), reconnect.wait_for_job()).await.unwrap();
        assert!(dir.join("pan-waiting").is_file() && !dir.join("pan-finished").exists());
        assert!(dir.join("wlan-identity").is_file());
        assert!(reconnect.discovery_job.is_none() && reconnect.pan_job.is_some());
        assert!(reconnect.quarantines("192.0.2.1:1234"));
        assert!(!reconnect.quarantines("192.0.2.2:1234"));
        println!("WLAN verified after {:.1} ms while PAN cleanup was still blocked", start.elapsed().as_secs_f64() * 1000.0);
        std::fs::write(dir.join("release-pan"), "").unwrap();
        tokio::time::timeout(Duration::from_secs(3), reconnect.wait_for_job()).await.unwrap();
        assert!(dir.join("pan-finished").is_file());
        assert!(!reconnect.quarantines("192.0.2.1:1234"));
    }

    #[test]
    fn live_mirrors_do_not_start_a_reconnect_job() {
        let serial = "192.0.2.1:1234".to_owned();
        let identity = "PAD".to_owned();
        let mut state = MirrorReconnect::default();
        let hardware_ids = [(serial.clone(), identity.clone())].into();
        let mirrors = [(identity.clone(), "source".into())].into();
        let known_hardware = HashSet::from([identity]);
        state.observe_selected(&[serial], &hardware_ids, &HashMap::new(), &mirrors, known_hardware.clone());
        state.start("auto", &known_hardware);
        assert!(state.pan_job.is_none() && state.discovery_job.is_none());
        assert!(state.last_scan.is_none());
    }

    #[tokio::test]
    async fn verified_wlan_standby_does_not_replace_usb_or_require_another_discovery() {
        let hardware = String::from("PAD");
        let wifi = String::from("adb-PAD-token (2)._adb-tls-connect._tcp");
        let mut identities = HashMap::from([(wifi.clone(), hardware.clone())]);
        let (selected, live_network) = select_devices(
            vec![hardware.clone(), wifi], "auto", &mut identities, &mut HashMap::new(),
            &HashMap::new(), &HashMap::new(),
        ).await;
        assert_eq!(selected, [hardware.clone()]);
        let mut reconnect = MirrorReconnect::default();
        reconnect.observe_selected(&selected, &identities, &HashMap::new(), &HashMap::new(), live_network);
        reconnect.start("auto", &[hardware].into());
        assert!(reconnect.discovery_job.is_none());
    }

    #[tokio::test]
    async fn stale_wlan_standby_yields_to_a_fresh_port_and_to_usb_removal() {
        const FIXTURE: &str = "USCREEN_TEST_WLAN_STANDBY";
        let Some(fixture) = std::env::var_os(FIXTURE) else {
            use std::os::unix::fs::PermissionsExt;
            let fixture = tempfile::tempdir().unwrap();
            let adb = fixture.path().join("adb");
            std::fs::write(&adb, r#"#!/bin/sh
case "$1 $2" in
    'mdns services') cat "$USCREEN_TEST_WLAN_STANDBY/offers" ;;
    connect\ *)
        printf '%s\n' "$2" >> "$USCREEN_TEST_WLAN_STANDBY/attempts"
        printf 'failed to connect to %s\n' "$2" ;;
    *) exit 1 ;;
esac
"#).unwrap();
            std::fs::set_permissions(&adb, std::fs::Permissions::from_mode(0o700)).unwrap();
            let path = std::env::join_paths(std::iter::once(fixture.path().to_owned())
                .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap()))).unwrap();
            let test = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "tests::stale_wlan_standby_yields_to_a_fresh_port_and_to_usb_removal", "--nocapture"])
                .env(FIXTURE, fixture.path()).env("PATH", path)
                .env_remove("USCREEN_MANAGE_ADB").output().unwrap();
            assert!(test.status.success(), "{}{}", String::from_utf8_lossy(&test.stdout),
                String::from_utf8_lossy(&test.stderr));
            return;
        };

        let dir = PathBuf::from(fixture);
        let known_hardware = HashSet::from(["PAD".into()]);
        let mut reconnect = MirrorReconnect::default();
        let usb = ready_adb_device("PAD device usb:1-1 transport_id:7").unwrap();
        reconnect.observe_usb_transports("auto", &[usb], &known_hardware);
        reconnect.filter_attached(&mut vec!["PAD".into()], &["PAD".into()]);
        let scan = |reconnect: &MirrorReconnect| {
            reconnect_tablets(Arc::clone(&reconnect.shared), known_hardware.clone(), MirrorReconnectJob::Discovery)
        };
        let stale = "adb-PAD-token _adb-tls-connect._tcp 192.0.2.1:1234\n";
        let fresh = "adb-PAD-fresh _adb-tls-connect._tcp 192.0.2.1:1235\n";
        let attempts = || std::fs::read_to_string(dir.join("attempts")).unwrap();
        std::fs::write(dir.join("offers"), stale).unwrap();
        scan(&reconnect).await;
        scan(&reconnect).await;
        assert_eq!(attempts(), "192.0.2.1:1234\n");

        std::fs::write(dir.join("offers"), format!("{stale}{fresh}")).unwrap();
        scan(&reconnect).await;
        assert_eq!(attempts(), "192.0.2.1:1234\n192.0.2.1:1235\n");

        reconnect.last_scan = Some(Instant::now());
        reconnect.observe_usb_transports("auto", &[], &known_hardware);
        reconnect.filter_attached(&mut vec![], &[]);
        assert!(reconnect.discovery_due(Instant::now()));
        std::fs::write(dir.join("offers"), stale).unwrap();
        scan(&reconnect).await;
        assert_eq!(attempts(), "192.0.2.1:1234\n192.0.2.1:1235\n192.0.2.1:1234\n");
    }

    #[test]
    fn failed_wlan_standby_cooldown_does_not_follow_usb_transport() {
        let now = Instant::now();
        let offer = adb_mdns::Offer {
            hardware: "PAD".into(), service: "adb-PAD-token".into(),
            endpoint: "192.0.2.1:1234".parse().unwrap(),
        };
        let route = MirrorReconnectTarget::Discovery(offer.clone());
        let hardware = HashSet::from(["PAD".into()]);
        let usb = [ready_adb_device("PAD device usb:1-1 transport_id:7").unwrap()];
        let mut reconnect = MirrorReconnect::default();

        reconnect.observe_usb_transports("wifi", &usb, &hardware);
        {
            let mut shared = reconnect.shared.lock().unwrap();
            shared.defer_failed_standby(&route, Some(7), MirrorProbe::Unavailable, now);
            assert!(!shared.standby_retry_deferred(&offer, now));
        }

        reconnect.observe_usb_transports("auto", &usb, &hardware);
        {
            let mut shared = reconnect.shared.lock().unwrap();
            shared.defer_failed_standby(&route, Some(7), MirrorProbe::WrongHardware, now);
            assert!(!shared.standby_retry_deferred(&offer, now));
            shared.defer_failed_standby(&route, Some(7), MirrorProbe::Unavailable, now);
            assert!(shared.standby_retry_deferred(&offer, now + Duration::from_secs(59)));
            assert!(!shared.standby_retry_deferred(&offer, now + Duration::from_secs(60)));
        }

        let replacement = [ready_adb_device("PAD device usb:1-1 transport_id:8").unwrap()];
        reconnect.observe_usb_transports("auto", &replacement, &hardware);
        let mut shared = reconnect.shared.lock().unwrap();
        shared.defer_failed_standby(&route, Some(7), MirrorProbe::Unavailable, now);
        assert!(!shared.standby_retry_deferred(&offer, now));
    }

    #[test]
    fn wlan_standby_requires_positive_adb_usb_metadata() {
        let now = Instant::now();
        let mut reconnect = MirrorReconnect::default();
        for row in [
            "emulator-5554 device transport_id:7",
            "PAD device transport_id:7",
            "PAD device usb: transport_id:7",
        ] {
            let device = ready_adb_device(row).unwrap();
            let hardware = HashSet::from([device.serial.clone()]);
            let offer = adb_mdns::Offer {
                hardware: device.serial.clone(), service: format!("adb-{}-token", device.serial),
                endpoint: "192.0.2.1:1234".parse().unwrap(),
            };
            reconnect.observe_usb_transports("auto", &[device], &hardware);
            let mut shared = reconnect.shared.lock().unwrap();
            shared.defer_failed_standby(&MirrorReconnectTarget::Discovery(offer.clone()),
                Some(7), MirrorProbe::Unavailable, now);
            assert!(!shared.standby_retry_deferred(&offer, now), "{row}");
        }

        let offer = adb_mdns::Offer {
            hardware: "PAD".into(), service: "adb-PAD-token".into(),
            endpoint: "192.0.2.1:1234".parse().unwrap(),
        };
        let hardware = HashSet::from(["PAD".into()]);
        let confirmed = ready_adb_device("PAD device usb:1-1 transport_id:7").unwrap();
        reconnect.observe_usb_transports("auto", &[confirmed], &hardware);
        {
            let mut shared = reconnect.shared.lock().unwrap();
            shared.defer_failed_standby(&MirrorReconnectTarget::Discovery(offer.clone()),
                Some(7), MirrorProbe::Unavailable, now);
            assert!(shared.standby_retry_deferred(&offer, now));
        }
        reconnect.last_scan = Some(now);
        let unconfirmed = ready_adb_device("PAD device transport_id:7").unwrap();
        reconnect.observe_usb_transports("auto", &[unconfirmed], &hardware);
        assert!(reconnect.discovery_due(now));
        assert!(!reconnect.shared.lock().unwrap().standby_retry_deferred(&offer, now));
    }

    #[test]
    fn remembered_pan_is_eligible_with_live_wlan_and_quarantines_only_its_own_endpoint() {
        let pan = "192.0.2.1:1234".to_owned();
        let endpoint = pan.parse().unwrap();
        let wifi = "adb-PAD-token._adb-tls-connect._tcp".to_owned();
        let identity = "PAD".to_owned();
        let reconnect = MirrorReconnect::default();
        let now = Instant::now();
        let mirrors = [(identity.clone(), "source".into())].into();
        let identities = [(pan.clone(), identity.clone()), (wifi.clone(), identity.clone())].into();
        let routes = [(pan.clone(), bluetooth::AdbLink::Pan("pan0".into()))].into();
        reconnect.observe_selected(&[pan.clone()], &HashMap::new(), &routes, &mirrors, HashSet::new());
        assert!(reconnect.shared.lock().unwrap().next_pan(now).is_none());
        let known_hardware = HashSet::from([identity.clone()]);
        reconnect.observe_selected(&[pan.clone()], &identities, &routes, &mirrors, known_hardware.clone());
        reconnect.filter_attached(&mut vec![], &[pan.clone(), wifi.clone()]);
        assert!(reconnect.shared.lock().unwrap().next_pan(now).is_none());

        reconnect.filter_attached(&mut vec![], &[wifi.clone()]);
        reconnect.observe_selected(&[wifi.clone()], &identities, &routes, &mirrors, known_hardware.clone());
        {
            let mut state = reconnect.shared.lock().unwrap();
            assert!(!state.needs_discovery(&known_hardware));
            assert_eq!(state.next_pan(now), Some((&identity, endpoint)));
            assert!(state.reserve(&MirrorReconnectTarget::Pan {
                hardware: identity, endpoint,
            }, None));
            assert!(state.next_pan(now).is_none());
        }
        let mut available = vec![pan.clone(), wifi.clone()];
        reconnect.filter_attached(&mut available, &[pan, wifi.clone()]);
        assert_eq!(available, [wifi]);
    }

    #[test]
    fn pending_discovery_for_the_same_tablet_does_not_block_pan() {
        let hardware = "PAD".to_owned();
        let endpoint = "192.0.2.1:1234".parse().unwrap();
        let mut state = MirrorReconnectState::default();
        state.remembered_pan.insert(hardware.clone(), RememberedPan::new(endpoint));
        assert!(state.reserve(&MirrorReconnectTarget::Discovery(adb_mdns::Offer {
            hardware: hardware.clone(), service: "adb-PAD-token".into(),
            endpoint: "192.0.2.2:1234".parse().unwrap(),
        }), None));
        assert!(state.is_pan_endpoint(endpoint));
        assert!(!state.is_pan_endpoint("192.0.2.2:1234".parse().unwrap()));
        assert_eq!(state.next_pan(Instant::now()), Some((&hardware, endpoint)));
    }

    #[test]
    fn pan_reservation_survives_an_empty_listing_after_an_uncertain_connect() {
        let mut state = MirrorReconnectState::default();
        assert!(state.reserve(&MirrorReconnectTarget::Pan {
            hardware: "PAD".into(), endpoint: "192.0.2.1:1234".parse().unwrap(),
        }, None));
        let pending = state.unconfirmed.front().unwrap();
        assert!(pending.must_quarantine(false, false, false));
        assert!(!pending.must_quarantine(true, false, false));
        assert!(pending.route.retry_verification(MirrorProbe::Unavailable));
        assert!(!pending.route.retry_verification(MirrorProbe::WrongHardware));
    }

    #[test]
    fn pan_loss_and_pending_verification_follow_the_endpoint_deadline() {
        let reconnect = MirrorReconnect::default();
        let hardware = "PAD".to_owned();
        let serial = "192.0.2.1:1234".to_owned();
        let endpoint = serial.parse().unwrap();
        let mut state = reconnect.shared.lock().unwrap();
        state.remembered_pan.insert(hardware.clone(), RememberedPan::new(endpoint));
        drop(state);
        reconnect.filter_attached(&mut vec![], std::slice::from_ref(&serial));
        let now = Instant::now();
        assert!(reconnect.shared.lock().unwrap().next_pan(now).is_none());
        reconnect.filter_attached(&mut vec![], &[]);
        let retry_after = now + MIRROR_SCAN_INTERVAL;
        {
            let mut state = reconnect.shared.lock().unwrap();
            assert_eq!(state.begin_pan_attempt(now), Some((hardware.clone(), endpoint, retry_after)));
            assert!(state.next_pan(now).is_none());
            assert!(state.reserve(&MirrorReconnectTarget::Pan { hardware: hardware.clone(), endpoint }, Some(retry_after)));
        }
        // An unconfirmed appearance and disappearance must not allow a new attempt.
        reconnect.filter_attached(&mut vec![serial.clone()], std::slice::from_ref(&serial));
        reconnect.filter_attached(&mut vec![], &[]);
        let mut state = reconnect.shared.lock().unwrap();
        assert!(state.begin_pending_check(MirrorReconnectJob::Pan, now).is_none());
        assert!(state.begin_pending_check(MirrorReconnectJob::Discovery, retry_after).is_none());
        let pending = state.begin_pending_check(MirrorReconnectJob::Pan, retry_after).unwrap();
        assert!(state.begin_pending_check(MirrorReconnectJob::Pan, retry_after).is_none());
        let retry_start = retry_after + Duration::from_secs(1);
        assert!(state.begin_pending_pan_retry(&pending.route, retry_start));
        assert!(state.ready_pending(MirrorReconnectJob::Pan, retry_after + MIRROR_SCAN_INTERVAL).is_none());
        let retry_after = retry_start + MIRROR_SCAN_INTERVAL;
        assert!(state.ready_pending(MirrorReconnectJob::Pan, retry_after).is_some());
        state.unconfirmed.pop_front();
        assert_eq!(state.next_pan(retry_after).unwrap().1, endpoint);
        drop(state);

        // A verified return retains the endpoint cooldown for rapid flaps.
        reconnect.filter_attached(&mut vec![], std::slice::from_ref(&serial));
        reconnect.observe_selected(
            std::slice::from_ref(&serial),
            &[(serial.clone(), hardware.clone())].into(),
            &[(serial.clone(), bluetooth::AdbLink::Pan("pan0".into()))].into(),
            &[(hardware.clone(), "source".into())].into(),
            [hardware.clone()].into(),
        );
        reconnect.filter_attached(&mut vec![], &[]);
        let state = reconnect.shared.lock().unwrap();
        assert!(state.next_pan(now).is_none());
        assert_eq!(state.next_pan(retry_after), Some((&hardware, endpoint)));
    }

    #[test]
    fn a_verified_pan_return_allows_only_one_early_retry() {
        let hardware = String::from("PAD");
        let endpoint = "192.0.2.1:1234".parse().unwrap();
        let route = MirrorReconnectTarget::Pan { hardware: hardware.clone(), endpoint };
        let mut state = MirrorReconnectState::default();
        state.remembered_pan.insert(hardware.clone(), RememberedPan::new(endpoint));

        let now = Instant::now();
        assert_eq!(state.begin_pan_attempt(now), Some((hardware.clone(), endpoint, now + MIRROR_SCAN_INTERVAL)));
        let early = now + Duration::from_secs(3);
        assert!(state.begin_pan_attempt(early).is_none());

        state.update_pan_verification(&route, PanVerification::Confirmed(now));
        state.attached.push(endpoint.to_string());
        assert!(state.begin_pan_attempt(early).is_none());
        state.attached.clear();
        let retry_after = early + MIRROR_SCAN_INTERVAL;
        assert_eq!(state.begin_pan_attempt(early), Some((hardware.clone(), endpoint, retry_after)));
        assert!(matches!(*state.remembered_pan[&hardware].verification.borrow(), PanVerification::Idle));

        state.update_pan_verification(&route, PanVerification::Confirmed(early));
        assert!(state.begin_pan_attempt(early + Duration::from_secs(1)).is_none());
        assert!(state.next_pan(retry_after).is_some());
    }

    #[tokio::test]
    async fn acknowledged_pan_can_settle_without_changing_quarantine_or_holding_wlan() {
        use MirrorProbe::{Unavailable, Verified, WrongHardware};

        let route = MirrorReconnectTarget::Pan {
            hardware: "PAD".into(), endpoint: "192.0.2.1:1234".parse().unwrap(),
        };
        let now = Instant::now();
        let deadline = now + MIRROR_SCAN_INTERVAL;
        let state = std::sync::Mutex::new(MirrorReconnectState::default());
        {
            let mut state = state.lock().unwrap();
            state.remembered_pan.insert("PAD".into(), RememberedPan::new(route.endpoint()));
            assert!(state.reserve(&route, Some(deadline)));
        }
        for (acknowledged, sequence, expected) in [
            (true, &[Unavailable, Unavailable, Verified][..], Verified),
            (true, &[Unavailable, Unavailable, Unavailable][..], Unavailable),
            (true, &[Unavailable, Unavailable, WrongHardware][..], Unavailable),
            (false, &[Unavailable][..], Unavailable),
            (true, &[WrongHardware][..], WrongHardware),
        ] {
            state.lock().unwrap().update_pan_verification(&route, PanVerification::InProgress(now));
            let mut probes = sequence.iter().copied().enumerate();
            let result = verify_connected_mirror(&state, &route, acknowledged, || {
                let (index, result) = probes.next().expect("unexpected additional identity check");
                if index == 2 {
                    let state = state.lock().unwrap();
                    assert!(matches!(*state.remembered_pan["PAD"].verification.borrow(), PanVerification::Idle));
                    assert_eq!(state.unconfirmed[0].check_after, Some(deadline));
                }
                std::future::ready(result)
            }).await;
            assert_eq!(result, expected);
            assert!(probes.next().is_none());
            assert_eq!(state.lock().unwrap().unconfirmed[0].check_after, Some(deadline));
        }
    }

    #[test]
    fn remembered_pan_rotates_missing_endpoints_and_forgets_removed_profiles() {
        let reconnect = MirrorReconnect::default();
        let pad = "PAD".to_owned();
        let other = "OTHER".to_owned();
        let first = "192.0.2.1:1234".to_owned();
        let second = "192.0.2.2:1234".to_owned();
        let mirrors = [(pad.clone(), "source".into()), (other.clone(), "source".into())].into();
        let identities = [(first.clone(), pad.clone()), (second.clone(), other.clone())].into();
        let routes = [(first.clone(), bluetooth::AdbLink::Pan("pan0".into())),
            (second.clone(), bluetooth::AdbLink::Pan("pan1".into()))].into();
        reconnect.observe_selected(&[first, second.clone()], &identities, &routes, &mirrors,
            [pad.clone(), other.clone()].into());
        {
            let mut state = reconnect.shared.lock().unwrap();
            let now = Instant::now();
            assert_eq!(state.next_pan(now).unwrap().0, &other);
            state.last_pan = Some(other.clone());
            assert_eq!(state.next_pan(now).unwrap().0, &pad);
        }
        reconnect.observe_selected(&[], &identities, &routes, &[(other.clone(), "source".into())].into(),
            HashSet::new());
        assert_eq!(reconnect.shared.lock().unwrap().next_pan(Instant::now()), Some((&other, second.parse().unwrap())));
    }

    #[test]
    fn unconfirmed_mirrors_are_quarantined_by_numeric_target_and_service_alias() {
        let state = MirrorReconnect::default();
        state.shared.lock().unwrap().unconfirmed.push_back(UnconfirmedMirror {
            route: MirrorReconnectTarget::Discovery(adb_mdns::Offer {
                hardware: "PAD".into(), service: "adb-PAD-token".into(),
                endpoint: "192.0.2.1:1234".parse().unwrap(),
            }),
            disconnect: true,
            uncertain_connect: false,
            check_after: None,
        });
        assert!(state.quarantines("192.0.2.1:1234"));
        assert!(state.quarantines("adb-PAD-token._adb-tls-connect._tcp"));
        assert!(!state.quarantines("192.0.2.2:1234"));
        assert!(!state.quarantines("PAD"));
    }

    #[tokio::test]
    async fn cancelled_discovery_can_retry_without_unblocking_the_numeric_endpoint() {
        let reconnect = MirrorReconnect::default();
        let alias = "adb-PAD-token._adb-tls-connect._tcp".to_owned();
        let offer = adb_mdns::Offer {
            hardware: "PAD".into(), service: "adb-PAD-token".into(),
            endpoint: "192.0.2.1:1234".parse().unwrap(),
        };
        let route = MirrorReconnectTarget::Discovery(offer.clone());
        let job = MirrorReconnectJob::Discovery;
        let now = Instant::now();
        {
            let mut state = reconnect.shared.lock().unwrap();
            let (first, retry) = state.reserve_discovery(offer.clone()).unwrap();
            assert!(first == route && !retry);
            assert!(state.ready_pending(job, now).is_none());
            assert!(!state.finish_pending_check(&route, false, false));
            state.attached.push(alias.clone());
            let (second, retry) = state.reserve_discovery(offer).unwrap();
            assert!(second == route && retry && state.unconfirmed.len() == 1);
        }
        let attached = vec![alias.clone(), route.endpoint().to_string()];
        for identity in ["OTHER", "PAD"] {
            let mut devices = attached.clone();
            let aliases = reconnect.filter_attached(&mut devices, &attached);
            assert_eq!(devices, [alias.clone()]);
            let (selected, _) = select_devices(
                devices, "wifi", &mut [(alias.clone(), identity.into())].into(), &mut HashMap::new(),
                &HashMap::new(), &aliases,
            ).await;
            assert_eq!(selected, if identity == "PAD" { vec![alias.clone()] } else { vec![] });
            assert!(reconnect.quarantines(&route.endpoint().to_string()));
        }
        let mut state = reconnect.shared.lock().unwrap();
        assert!(state.begin_pending_check(job, now).is_some());
        state.unconfirmed[0].disconnect = true;
        assert!(!state.finish_pending_check(&route, false, true));
        assert_eq!(state.unconfirmed.len(), 1);
        assert!(!state.unconfirmed[0].disconnect);
        assert!(!state.finish_pending_check(&route, true, false));
        assert!(state.unconfirmed.is_empty());
    }

    #[test]
    fn configured_mirrors_keep_network_role_with_usb_present_and_pan_preferred() {
        let wifi = "adb-PAD-token._adb-tls-connect._tcp";
        let pan = "192.0.2.1:1234";
        let mut devices = ["PAD", "source", wifi, pan].map(str::to_owned).to_vec();
        let ids = [(wifi.to_owned(), "PAD".into()), (pan.to_owned(), "PAD".into())].into();
        let mirrors = [("PAD".into(), "source".into())].into();
        let routes = [(pan.to_owned(), bluetooth::AdbLink::Pan("bnep0".into()))].into();
        prefer_configured_mirrors(&mut devices, &ids, &mirrors);
        assert_eq!(dedupe_by_hardware(devices, &ids, &routes, Some(&mirrors)), [pan, "source"]);
    }

    #[test]
    fn unresolved_network_devices_cannot_take_a_display_slot() {
        for mirrors in [HashMap::new(), [("PAD".into(), "source".into())].into()] {
            let mut devices = ["source", "192.0.2.1:1234"].map(str::to_owned).to_vec();
            prefer_configured_mirrors(&mut devices, &Default::default(), &mirrors);
            assert_eq!(devices, ["source"]);
        }
    }

    #[test]
    fn address_reuse_retires_only_a_slot_with_a_confirmed_new_owner() {
        let endpoint = "192.0.2.1:1234";
        assert!(!network_owner_changed(endpoint, "PAD-A", &HashMap::new()));
        for hardware in ["PAD-A", "PAD-B"] {
            let ids = [(endpoint.to_owned(), hardware.to_owned())].into();
            assert_eq!(network_owner_changed(endpoint, "PAD-A", &ids), hardware == "PAD-B");
        }
    }

    #[tokio::test]
    async fn losing_the_adb_server_invalidates_cleanup_ownership_but_keeps_quarantine() {
        let endpoint = "192.0.2.1:1234";
        let mut reconnect = MirrorReconnect::default();
        reconnect.shared.lock().unwrap().unconfirmed.push_back(UnconfirmedMirror {
            route: MirrorReconnectTarget::Pan { endpoint: endpoint.parse().unwrap(), hardware: "PAD".into() },
            disconnect: true,
            uncertain_connect: false,
            check_after: None,
        });
        reconnect.pan_job = Some(tokio::spawn(std::future::pending()));
        reconnect.discovery_job = Some(tokio::spawn(std::future::pending()));
        reconnect.forget_server().await;
        assert!(reconnect.pan_job.is_none() && reconnect.discovery_job.is_none());
        assert!(reconnect.quarantines(endpoint));
        assert!(!reconnect.shared.lock().unwrap().unconfirmed[0].disconnect);
    }

    #[test]
    fn mirror_selection_follows_identity_and_does_not_save_a_temporary_fallback() {
        use config::MirrorSourceId::{Tablet, X11Output};
        use input::MirrorSelection::{Next, Source};
        let first = Tablet("first".into());
        let third = Tablet("third".into());
        let physical = X11Output("DP-3-1".into());
        let other = X11Output("DP-3-2".into());
        let displays = [(first.clone(), 1), (third.clone(), 3), (physical.clone(), 4)];
        let mut selected = None;
        assert_eq!(select_mirror_source("third", &displays, &mut selected, None, None), Some(&displays[1]));
        assert_eq!(select_mirror_source("third", &displays, &mut selected, Some(&third), Some(Next)), Some(&displays[2]));
        assert_eq!(selected.as_ref(), Some(&physical));

        let fallback = [(third.clone(), 3)];
        assert_eq!(select_mirror_source("third", &fallback, &mut selected, Some(&third), Some(Next)), Some(&fallback[0]));
        assert_eq!(selected.as_ref(), Some(&physical));
        let renumbered = [(third.clone(), 3), (other, 4), (physical.clone(), 5)];
        assert_eq!(select_mirror_source("third", &renumbered, &mut selected, None, None), Some(&renumbered[2]));
        assert_eq!(select_mirror_source("third", &displays, &mut selected, Some(&first), Some(Next)), Some(&displays[1]));
        assert_eq!(selected.as_ref(), Some(&third));
        assert_eq!(select_mirror_source("third", &[], &mut selected, None, Some(Source(physical.clone()))), None);
        assert_eq!(selected.as_ref(), Some(&physical));
        assert_eq!(select_mirror_source("third", &fallback, &mut selected, Some(&third), Some(Source(third.clone()))), Some(&fallback[0]));
        assert_eq!(selected.as_ref(), Some(&third));
    }

    #[tokio::test]
    async fn cold_mirror_rebind_stops_before_reverse_and_retries_in_manual_mode() {
        const FIXTURE_DIR: &str = "USCREEN_MIRROR_REBIND_TEST_DIR";
        let Some(dir) = std::env::var_os(FIXTURE_DIR) else {
            use std::os::unix::fs::PermissionsExt;
            let dir = tempfile::tempdir().unwrap();
            let adb = dir.path().join("adb");
            std::fs::write(&adb, r#"#!/bin/sh
set -eu
cd "$USCREEN_MIRROR_REBIND_TEST_DIR"
test "$1" = "-s" && test "$2" = "fixture"
shift 2
case "$1" in
  reverse)
    case "$2" in
      --list)
        printf 'list\n' >> events
        if test -f listing_failed; then exit 1; fi
        forward=39697
        if test -f matching_forward; then forward=39801; fi
        if test -f relay_port; then read -r forward < relay_port; fi
        printf 'fixture tcp:8890 tcp:%s\nfixture tcp:8891 tcp:39800\n' "$forward"
        ;;
      tcp:8890)
        test -f stopped
        printf 'video\n' >> events
        ;;
      tcp:8891)
        test -f stopped
        printf 'input\n' >> events
        if test ! -f reverse_failed; then touch reverse_failed; exit 1; fi
        ;;
      *) exit 90 ;;
    esac
    ;;
  shell)
    case "${2:-}" in
      'am force-stop com.uscreen.media || '*)
        printf 'stop\n' >> events
        if test ! -f stop_failed; then touch stop_failed; exit 1; fi
        touch stopped
        ;;
      '')
        test -f stopped
        while IFS= read -r line; do
          case "$line" in
            "am start "*)
              printf 'start\n' >> events
              if test ! -f start_failed; then touch start_failed; exit 1; fi
              ;;
            "printf 'USCREEN_SPEAKER_READY\n'")
              printf 'media\n' >> events
              while test ! -f media_release; do sleep 0.01; done
              if test -f media_disconnect; then exit 1; fi
              printf 'USCREEN_SPEAKER_READY\n'
              ;;
          esac
        done
        ;;
      *) exit 91 ;;
    esac
    ;;
  *) exit 92 ;;
esac
"#).unwrap();
            std::fs::set_permissions(&adb, std::fs::Permissions::from_mode(0o700)).unwrap();
            let path = std::env::join_paths(std::iter::once(dir.path().to_owned())
                .chain(std::env::split_paths(&std::env::var_os("PATH").unwrap()))).unwrap();
            let test = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "tests::cold_mirror_rebind_stops_before_reverse_and_retries_in_manual_mode"])
                .env(FIXTURE_DIR, dir.path()).env("PATH", path)
                .env_remove("USCREEN_MANAGE_ADB").output().unwrap();
            assert!(test.status.success() && dir.path().join("events").exists(),
                "{}{}", String::from_utf8_lossy(&test.stdout), String::from_utf8_lossy(&test.stderr));
            return;
        };

        let (target, _) = watch::channel(None);
        let (monitors, _) = watch::channel(input::MirrorMonitors::default());
        let mirror = MirrorControl {
            port: 39800,
            video_token: "fixture".into(),
            speaker_token: "fixture".into(),
            speaker_route: watch::channel(SpeakerRoute::Unspecified).0,
            input_token: "fixture".into(),
            codec: watch::channel(None).0,
            selection: Arc::default(),
            monitors,
            target,
            video_switch: Arc::default(),
            video_relay: None,
            role_targets: None,
            prefer_preview: false,
            restart_pending: std::sync::atomic::AtomicBool::new(false),
            device_slot: input::InputDeviceSlot::new(0),
        };
        let mapped = input::MirrorTarget::Card(3);
        let source = MirrorSource { name: "source", video_port: 39801, target: Some(mapped.clone()),
            on_demand: false, codec: capture::Codec::Hevc };
        assert!(!mirror.can_route(false));
        let expected = MirrorRoute { video_port: 39801, forward_port: 39801, transport_id: Some(1),
            codec: capture::Codec::Hevc };
        let old_codec = MirrorRoute { codec: capture::Codec::H264, ..expected };
        let same_codec = MirrorRoute { video_port: 39802, ..expected };
        assert!(!old_codec.can_switch_warm(expected) && same_codec.can_switch_warm(expected));
        let matching_forward = std::path::PathBuf::from(&dir).join("matching_forward");
        std::fs::write(&matching_forward, "").unwrap();
        mirror.set_codec(Some(old_codec.codec));
        for attempt in 0..5 {
            let ready = mirror.can_route(attempt == 0 || attempt == 4);
            assert!(ready, "a manually opened mirror must remain eligible during repair");
            // The last pass repairs an incomplete pair with an unchanged
            // route key. A matching control-port row is not transport proof.
            let check_confirmed_route = attempt == 4;
            let previous = if attempt == 0 { Some(old_codec) } else { check_confirmed_route.then_some(expected) };
            let (route, app_started) = reconcile_mirror("fixture", Some(1), Some(source.clone()), &mirror,
                previous, check_confirmed_route, false, "com.uscreen.media", SpeakerRoute::Unspecified, None).await;
            if attempt == 0 {
                // The old ADB forwards still match. Only a format change
                // forces this attempt through the verified stop path.
                std::fs::remove_file(&matching_forward).unwrap();
                assert_eq!(*mirror.codec.borrow(), Some(capture::Codec::H264));
            } else if attempt == 1 {
                assert!(mirror.codec.borrow().is_none());
            }
            if attempt < 3 {
                assert!(route.is_none() && !app_started);
                assert!(mirror.target.borrow().is_none());
                assert!(mirror.can_route(false));
            } else {
                assert_eq!(route, Some(expected));
                assert!(app_started);
                assert_eq!(mirror.target.borrow().as_ref(), Some(&mapped));
                assert_eq!(*mirror.codec.borrow(), Some(capture::Codec::Hevc));
                assert!(!mirror.can_route(false));
            }
        }
        let event_log = std::path::PathBuf::from(dir).join("events");
        let events = std::fs::read_to_string(&event_log).unwrap();
        assert_eq!(events.lines().collect::<Vec<_>>(), [
            "list", "stop",
            "list", "stop", "video", "input",
            "list", "stop", "video", "input", "start",
            "list", "stop", "video", "input", "start",
            "list", "stop", "video", "input", "start",
        ]);
        let pan = MirrorReconnectTarget::Pan {
            hardware: "PAD".into(), endpoint: "192.0.2.1:1234".parse().unwrap(),
        };
        let state = std::sync::Mutex::new(MirrorReconnectState::default());
        state.lock().unwrap().remembered_pan.insert("PAD".into(), RememberedPan::new(pan.endpoint()));
        let listing_started = Instant::now();
        state.lock().unwrap().update_pan_verification(&pan, PanVerification::InProgress(listing_started));
        let publish_pan = async {
            while !std::fs::read_to_string(&event_log).unwrap()[events.len()..]
                .starts_with("list\nstop\nvideo\ninput\nmedia\n")
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            state.lock().unwrap().update_pan_verification(&pan, PanVerification::Confirmed(Instant::now()));
            std::fs::write(event_log.with_file_name("media_release"), "").unwrap();
        };
        let device_events = adb_server::DeviceEvents::start();
        let mut fallback = WlanFallback {
            reconnect_state: &state, device_events: &device_events, generation: device_events.generation(),
            hardware: "PAD", serial: "fixture", listing_started, deferred: false,
        };
        let switch = reconcile_mirror("fixture", Some(1),
            Some(source.clone()), &mirror,
            None, false, false, "com.uscreen.media", SpeakerRoute::ConfirmedNetwork, Some(&mut fallback));
        let ((route, app_started), ()) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(switch, publish_pan)
        }).await.unwrap();
        assert!(route.is_none() && !app_started && mirror.can_route(false));
        assert!(fallback.deferred);
        let afterward = std::fs::read_to_string(&event_log).unwrap();
        assert_eq!(&afterward[events.len()..], "list\nstop\nvideo\ninput\nmedia\n");
        state.lock().unwrap().update_pan_verification(&pan, PanVerification::Idle);
        fallback.listing_started = Instant::now();
        let (route, app_started) = reconcile_mirror("fixture", Some(1),
            Some(source.clone()), &mirror,
            None, false, false, "com.uscreen.media", SpeakerRoute::ConfirmedNetwork, Some(&mut fallback)).await;
        assert_eq!(route, Some(expected));
        assert!(app_started && !fallback.deferred);
        assert_eq!(*mirror.speaker_route.borrow(), SpeakerRoute::ConfirmedNetwork);
        let ended = std::fs::read_to_string(&event_log).unwrap();
        assert_eq!(&ended[afterward.len()..], "list\nstop\nvideo\ninput\nmedia\nstart\n");
        std::fs::write(event_log.with_file_name("media_disconnect"), "").unwrap();
        let (route, app_started) = reconcile_mirror("fixture", Some(1),
            Some(source.clone()), &mirror,
            None, false, false, "com.uscreen.media", SpeakerRoute::ConfirmedNetwork, Some(&mut fallback)).await;
        assert!(route.is_none() && !app_started && !fallback.deferred);
        let disconnected = std::fs::read_to_string(&event_log).unwrap();
        assert_eq!(&disconnected[ended.len()..], "list\nstop\nvideo\ninput\nmedia\n");
        fallback.generation = device_events.generation().wrapping_add(1);
        assert!(defer_wlan(&mut Some(&mut fallback), true).await);

        // A disappearing source can lose the relay target even when a failed
        // ADB list leaves both old forwards installed on the tablet.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_port = backend.local_addr().unwrap().port();
        let (_shutdown, shutdown) = watch::channel(false);
        let relay = mirror_video::MirrorVideoRelay::start(listener, mirror.video_token.clone(), shutdown).unwrap();
        let mirror = MirrorControl { video_relay: Some(relay), ..mirror };
        let relay = mirror.video_relay.as_ref().unwrap();
        let source = MirrorSource { video_port: backend_port, on_demand: true,
            codec: capture::Codec::H264, ..source };
        let previous = mirror.route(&source, Some(1), true);
        relay.select(backend_port);
        std::fs::write(event_log.with_file_name("listing_failed"), "").unwrap();
        let (route, started) = reconcile_mirror("fixture", Some(1), None, &mirror, Some(previous),
            false, false, "com.uscreen.media", SpeakerRoute::BluetoothPan, None).await;
        assert_eq!(route, Some(previous));
        assert!(!started && !relay.is_selected(backend_port));
        std::fs::remove_file(event_log.with_file_name("listing_failed")).unwrap();
        std::fs::write(event_log.with_file_name("relay_port"), format!("{}\n", relay.port)).unwrap();
        std::fs::remove_file(event_log.with_file_name("media_disconnect")).unwrap();
        let (route, started) = reconcile_mirror("fixture", Some(1), Some(source), &mirror, Some(previous),
            false, false, "com.uscreen.media", SpeakerRoute::BluetoothPan, None).await;
        assert_eq!(route, Some(previous));
        assert!(started && relay.is_selected(backend_port));
        assert_eq!(*mirror.speaker_route.borrow(), SpeakerRoute::BluetoothPan);
        assert_eq!(*mirror.codec.borrow(), Some(capture::Codec::H264));
    }

    #[tokio::test]
    async fn wlan_waits_briefly_for_a_recent_pan_connection_attempt() {
        use futures_util::FutureExt;

        let route = MirrorReconnectTarget::Pan {
            hardware: "PAD".into(), endpoint: "192.0.2.1:1234".parse().unwrap(),
        };
        let wlan = "192.0.2.2:1234";
        let state = std::sync::Mutex::new(MirrorReconnectState::default());
        state.lock().unwrap().remembered_pan.insert("PAD".into(), RememberedPan::new(route.endpoint()));
        let listing = Instant::now();
        assert!(!preferred_pan_ready(&state, "PAD", wlan, listing, true).await);
        let stale = listing - PAN_VERIFICATION_GRACE - Duration::from_millis(1);
        state.lock().unwrap().update_pan_verification(&route, PanVerification::InProgress(stale));
        assert_eq!(preferred_pan_ready(&state, "PAD", wlan, listing, true).now_or_never(), Some(false));

        let reconnecting = listing - Duration::from_millis(1);
        state.lock().unwrap().update_pan_verification(&route, PanVerification::InProgress(reconnecting));
        assert!(!preferred_pan_ready(&state, "PAD", wlan, listing, false).await);
        assert!(!preferred_pan_ready(&state, "PAD", wlan, listing, true).await);

        state.lock().unwrap().update_pan_verification(&route, PanVerification::InProgress(Instant::now()));
        let failed_connect = preferred_pan_ready(&state, "PAD", wlan, listing, true);
        tokio::pin!(failed_connect);
        assert!(futures_util::poll!(&mut failed_connect).is_pending());
        state.lock().unwrap().update_pan_verification(&route, PanVerification::Idle);
        assert_eq!(failed_connect.now_or_never(), Some(false));

        let fresh_listing = Instant::now();
        state.lock().unwrap().update_pan_verification(&route, PanVerification::InProgress(fresh_listing - Duration::from_millis(1)));
        let publish = async {
            tokio::task::yield_now().await;
            state.lock().unwrap().update_pan_verification(&route, PanVerification::Confirmed(fresh_listing));
        };
        let (ready, ()) = tokio::join!(preferred_pan_ready(&state, "PAD", wlan, fresh_listing, true), publish);
        assert!(ready);
        assert!(!preferred_pan_ready(&state, "OTHER", wlan, listing, true).await);
        assert!(!preferred_pan_ready(&state, "PAD", "192.0.2.1:1234", listing, true).await);
        assert!(!preferred_pan_ready(&state, "PAD", wlan, fresh_listing + Duration::from_millis(1), true).await);
    }

    #[tokio::test]
    async fn relaunch_cooldown_consumes_requests_without_waking_the_monitor() {
        use futures_util::FutureExt;

        let (sender, mut requests) = watch::channel(());
        let mut backoff = RelaunchBackoff::default();
        sender.send_replace(());
        assert_eq!(backoff.wait_for_request(&mut requests).now_or_never(), Some(()));

        let now = Instant::now();
        let delay = backoff.record_attempt(now);
        assert_eq!(delay, Duration::from_secs(10));
        sender.send_replace(());
        sender.send_replace(());
        assert!(backoff.wait_for_request(&mut requests).now_or_never().is_none());
        assert!(!requests.has_changed().unwrap());
        assert!(backoff.ready_at(now + delay));

        for _ in 0..12 {
            backoff.record_attempt(now);
        }
        assert_eq!(backoff.delay, RELAUNCH_WAIT_MAX);
    }

    #[test]
    fn automatic_tablet_limit_is_default_and_numbers_round_trip() {
        for (source, expected) in [
            ("", toml::Value::String("auto".into())),
            ("max_tablets = \"auto\"", toml::Value::String("auto".into())),
            ("max_tablets = 3", toml::Value::Integer(3)),
        ] {
            let mut config: config::FileConfig = toml::from_str(source).unwrap();
            config.sanitize();
            let serialized = toml::Value::try_from(config).unwrap();
            assert_eq!(serialized["max_tablets"], expected);
        }
        assert_eq!(config::TabletLimit::Auto.capacity(6, 8890, 8891), 6);
        assert_eq!(config::TabletLimit::Fixed(3).capacity(6, 8890, 8891), 3);
        assert_eq!(config::TabletLimit::Auto.capacity(0, 8890, 8891), 0);
        assert_eq!(config::TabletLimit::Auto.capacity(6, 8890, 8892), 1);
        assert_eq!(config::TabletLimit::Auto.capacity(6, 65532, 65533), 2);
    }

    #[test]
    fn a_device_without_the_app_cannot_take_a_tablet_slot() {
        let devices = ["spare-pad", "left", "s5e", "unknown", "right"].map(String::from).into();
        let app_states = std::collections::HashMap::from([
            ("spare-pad".into(), Some(false)),
            ("left".into(), Some(true)),
            ("s5e".into(), Some(true)),
            ("unknown".into(), None),
            ("right".into(), Some(true)),
        ]);
        let tablets = eligible_tablets(devices, &app_states, |_| false);
        assert_eq!(tablets, ["left", "s5e", "right"]);
        assert_eq!(pick_device(&tablets, Some("s5e"), |_| None, |_| true).as_deref(), Some("s5e"));
        assert_eq!(pick_device(&tablets, None, |_| None, |_| true).as_deref(), Some("left"));
    }

    #[test]
    fn assigned_tablets_keep_their_own_outputs_when_the_primary_disconnects() {
        let attached = ["middle", "right", "left"].map(String::from);
        let preference = |serial: &str| match serial {
            "left" => Some(0), "middle" => Some(1), "right" => Some(2), _ => None,
        };
        assert_eq!(pick_device(&attached, None, preference, |_| true).as_deref(), Some("left"));
        assert_eq!(pick_device(&attached[..2], Some("left"), preference, |_| true), None);
        assert_eq!(pick_device(&attached, Some("middle"), preference, |_| true).as_deref(), Some("middle"));
        assert_eq!(extra_display_slot(3, Some(2), |_| false, |_| true), Some(2));
        assert_eq!(extra_display_slot(3, None, |_| false, |slot| slot == 1), Some(2));
        assert_eq!(extra_display_slot(3, None, |slot| slot == 2, |_| true), None);
    }

    #[test]
    fn role_slot_preflight_cannot_take_a_disconnected_tablets_saved_slot() {
        let mut cfg = config::FileConfig::default();
        cfg.tablets.entry("temporarily-away".into()).or_default().display_slot = Some(1);
        cfg.tablets.entry("switch-requester".into()).or_default().display_slot = Some(3);
        assert_eq!(free_role_slot(&cfg, "switch-requester", 4, Some(1), |_| false), Some(2));
        assert_eq!(free_role_slot(&cfg, "switch-requester", 4, Some(3), |slot| slot == 2), Some(3));
        assert_eq!(free_role_slot(&cfg, "switch-requester", 4, Some(3), |slot| slot > 1), None);
    }

    #[test]
    fn unknown_app_status_preserves_an_existing_slot_but_cannot_claim_one() {
        let devices = ["existing", "new", "stopped"].map(String::from).to_vec();
        let status = [("existing".into(), None), ("stopped".into(), Some(false))].into();
        assert_eq!(eligible_tablets(devices, &status, |serial| serial != "new"), ["existing"]);
    }

    #[test]
    fn manual_slots_follow_app_visibility_even_if_the_process_lives_on() {
        let header = "ACTIVITY MANAGER ACTIVITIES (dumpsys activity activities)\n";
        let record = "    * Hist  #0: ActivityRecord{123 u0 com.uscreen/.MainActivity t1 d0}\n";
        for (details, expected) in [
            ("mVisibleRequested=true mVisible=true mClientVisible=true", Some(true)),
            ("mVisibleRequested=false mVisible=true mClientVisible=true", Some(false)),
            ("keysPaused=false inHistory=true visible=true sleeping=false", Some(true)),
            ("keysPaused=false inHistory=true visible=false sleeping=false", Some(false)),
            ("state=UNKNOWN", None),
        ] {
            assert_eq!(parse_app_visibility(&format!("{header}{record}      {details}"), "com.uscreen"), expected);
        }
        assert_eq!(parse_app_visibility(header, "com.uscreen"), Some(false));
        assert_eq!(parse_app_visibility("Permission Denial: cannot dump activity", "com.uscreen"), None);
    }

    #[test]
    fn alternate_android_package_is_safe_to_pass_to_the_adb_shell() {
        assert!(valid_android_package("com.uscreen.media"));
        for invalid in ["com.uscreen;id", "com.uscreen media", "com..media", "com.2media", ""] {
            assert!(!valid_android_package(invalid));
        }
    }

    #[test]
    fn package_probe_requires_a_complete_android_reply() {
        for (reply, expected) in [
            ("package:/data/app/base.apk\r\n\r\nUSCREEN_PACKAGE_STATUS=0\r\n", Some(true)),
            ("package:/data/app/base.apk\npackage:/data/app/split.apk\n\nUSCREEN_PACKAGE_STATUS=0\n", Some(true)),
            ("\r\nUSCREEN_PACKAGE_STATUS=1\r\n", Some(false)),
            ("", None),
            ("package:/data/app/base.apk\n", None),
            ("\nUSCREEN_PACKAGE_STATUS=0\n", None),
            ("warning\n\nUSCREEN_PACKAGE_STATUS=1\n", None),
            ("\nUSCREEN_PACKAGE_STATUS=127\n", None),
            ("\nUSCREEN_PACKAGE_STATUS=", None),
            ("\nUSCREEN_PACKAGE_STATUS=1", None),
            ("\nUSCREEN_PACKAGE_STATUS=1\ntrailing output\n", None),
        ] {
            assert_eq!(parse_package_probe_result(reply), expected, "{reply:?}");
        }
    }

    #[test]
    fn a_reused_tablet_slot_resolves_rates_from_its_own_profile_and_defaults() {
        let cfg = config::FileConfig {
            fps: 30, bitrate: 44_000, quality: 16, stream_scale: 1,
            ..Default::default()
        };
        let profile = config::TabletProfile {
            fps: Some(20), bitrate: Some(4_000), quality: Some(26), stream_scale: Some(2),
            low_bitrate_software_avc: Some(true),
            ..Default::default()
        };
        let mut settings = capture::EncoderSettings {
            encoder: "h264_vaapi".into(),
            tablet_software_avc: false,
            tablet_hevc_vaapi: false,
            fps: cfg.fps, bitrate: cfg.bitrate, quality: cfg.quality, stream_scale: cfg.stream_scale,
            fps_choice: cfg.fps, fps_global_auto: false, panel_fps: None,
            width: cfg.width, height: cfg.height, width_mm: 0, height_mm: 0,
            requested_fps: Default::default(),
            requested_bitrate: Default::default(),
        };
        let cli = CliRates { fps: Some(60), tablet_software_avc: true, ..Default::default() };
        cli.apply(&mut settings, &cfg, Some(&profile));
        settings.refresh_fps();
        assert_eq!((settings.fps, settings.bitrate, settings.quality, settings.stream_scale),
                   (20, 4_000, 26, 2));
        assert_eq!(settings.requested_fps.value, None);
        assert_eq!(settings.requested_bitrate.value, None);
        assert_eq!(settings.encoder, "h264_vaapi");
        assert_eq!(settings.effective_encoder(), "libx264");
        settings.bitrate = 5_000;
        assert_eq!(settings.effective_encoder(), "libx264");
        settings.bitrate = 5_001;
        assert_eq!(settings.effective_encoder(), "h264_vaapi");

        cli.apply(&mut settings, &cfg, None);
        settings.refresh_fps();
        assert_eq!((settings.fps, settings.bitrate, settings.quality, settings.stream_scale),
                   (60, 44_000, 16, 1));
        assert_eq!(settings.effective_encoder(), "h264_vaapi");

        let auto = config::FileConfig { fps: config::AUTO_FPS, ..cfg };
        let fast = config::TabletProfile {
            fps: Some(90), panel_fps: Some(120), hevc_vaapi: Some(true), ..Default::default()
        };
        let slow = config::TabletProfile { fps: Some(30), panel_fps: Some(60), ..Default::default() };
        let rates = CliRates { tablet_hevc_vaapi: true, ..Default::default() };
        settings.width = 1920;
        settings.height = 1200;
        rates.apply(&mut settings, &auto, Some(&fast));
        settings.refresh_fps();
        assert_eq!((settings.frame_rate_choice(), settings.fps), (config::AUTO_FPS, 120));
        assert_eq!(settings.codec(), capture::Codec::Hevc);
        settings.bitrate = 4_000;
        settings.fps = 30;
        assert_eq!(settings.effective_encoder(), "hevc_vaapi");
        rates.apply(&mut settings, &auto, Some(&slow));
        settings.refresh_fps();
        assert_eq!((settings.frame_rate_choice(), settings.fps), (config::AUTO_FPS, 60));
        assert_eq!(settings.codec(), capture::Codec::H264);

        let previous = settings.clone();
        settings.requested_fps.record(config::AUTO_FPS);
        settings.requested_bitrate.record(5_000);
        let mut stored = slow.clone();
        save_tablet_rates(&mut stored, &settings, &previous, false, true);
        assert_eq!(stored.bitrate, None);
        save_tablet_rates(&mut stored, &settings, &previous, false, false);
        assert_eq!(stored.bitrate, Some(5_000));
        assert_eq!((stored.fps, stored.panel_fps), (Some(config::AUTO_FPS), Some(60)));

        let (sender, _) = watch::channel(settings.clone());
        let edits = live_rates::RateEdits { fps: Some(60), bitrate: Some(9_000), quality: Some(19) };
        rates.apply_live(&sender, edits, None);
        {
            let live = sender.borrow();
            assert_eq!(live.requested_bitrate, settings.requested_bitrate);
            assert_eq!(live.bitrate, settings.bitrate);
            assert_eq!(live.quality, 19);
            assert_eq!(live.panel_fps, Some(60));
            assert_eq!(live.stream_scale, settings.stream_scale);
        }
        let mut former = settings;
        former.requested_fps.value = None;
        former.requested_bitrate.value = None;
        let (reused, _) = watch::channel(former);
        rates.apply_live(&reused, edits, Some(&slow));
        assert_eq!(reused.borrow().bitrate, 9_000);
        assert!(!reused.borrow().fps_global_auto);
    }

    #[test]
    fn adb_reverse_keeps_android_ports_fixed_for_each_host_session() {
        for (video, input) in [(8890, 8891), (8892, 8893), (8894, 8895), (9000, 9001)] {
            let ports = reverse_ports(video, input);
            assert_eq!(ports, [(8890, video), (8891, input)]);
            for (device, host) in ports {
                let command = adb_reverse_command("test-tablet", device, host);
                let args: Vec<_> = command.as_std().get_args().map(|a| a.to_str().unwrap()).collect();
                assert_eq!(args, ["-s", "test-tablet", "reverse", &format!("tcp:{device}"), &format!("tcp:{host}")]);
            }
        }
    }

    #[test]
    fn adb_listing_preserves_spaces_added_by_mdns() {
        let alias = "adb-5bd76a8e-8GI0GC (2)._adb-tls-connect._tcp";
        let row = format!("{alias}\t device product:lineage_TB8704 model:Lenovo_TB_8704F transport_id:18");
        let parsed = ready_adb_device(&row).unwrap();
        assert_eq!(parsed.serial, alias);
        assert_eq!(parsed.transport_id, Some(18));
        assert!(!parsed.has_usb_path);
        assert_eq!(transport_of(&parsed.serial), Transport::Network);
        assert_eq!(ready_adb_device("5bd76a8e\tdevice").unwrap().serial, "5bd76a8e");
        assert!(ready_adb_device("PAD device usb:1-1 transport_id:7").unwrap().has_usb_path);
        assert!(!ready_adb_device("PAD device usb: transport_id:7").unwrap().has_usb_path);
        assert!(ready_adb_device(&format!("{alias} unauthorized transport_id:18")).is_none());
        assert!(ready_adb_device("List of devices attached").is_none());
    }

    #[test]
    fn tells_network_serials_from_usb_ones() {
        assert!(is_network_serial("192.168.1.20:5555"));
        assert!(is_network_serial("adb-R52WA0A0KED-aBcDeF._adb-tls-connect._tcp"));
        assert!(is_network_serial("adb-R52WA0A0KED-aBcDeF._adb-tls-pairing._tcp"));
        assert!(!is_network_serial("R52WA0A0KED"));
        assert!(!is_network_serial("emulator-5554"));
    }

    #[test]
    fn reverse_list_is_checked_for_both_ports() {
        let both = "UsbFfs tcp:8890 tcp:8890\nUsbFfs tcp:8891 tcp:8891\n";
        assert!(reverse_present(both, 8890, 8891));
        assert!(!reverse_present("", 8890, 8891));
        assert!(!reverse_present("UsbFfs tcp:8890 tcp:8890\n", 8890, 8891));
        // A second tablet keeps the device-side ports and moves the host side.
        let second = "UsbFfs tcp:8890 tcp:8892\nUsbFfs tcp:8891 tcp:8893\n";
        assert!(reverse_present(second, 8892, 8893));
        assert!(!reverse_present(second, 8890, 8891));
        let partial = "UsbFfs tcp:8890 tcp:8892\nUsbFfs tcp:8891 tcp:8897\n";
        assert!(reverse_maps(partial, 8890, 8892));
        assert!(!reverse_maps(partial, 8891, 8893));
    }

    #[test]
    fn one_tablet_over_usb_and_wifi_is_listed_once() {
        let devices = vec!["R52W10ABCDE".to_string(), "192.168.1.20:5555".to_string()];
        let ids = std::collections::HashMap::from([(
            "192.168.1.20:5555".to_string(),
            "R52W10ABCDE".to_string(),
        )]);
        assert_eq!(dedupe_by_hardware(devices, &ids, &Default::default(), None), vec!["R52W10ABCDE".to_string()]);
    }

    #[test]
    fn higher_preview_rate_requires_a_known_local_usb_or_non_pan_link() {
        let android = "192.0.2.2:4242";
        assert!(preview_link_has_headroom("usb-tablet", None, true));
        assert!(preview_link_has_headroom(android, Some(&bluetooth::AdbLink::NonPan), true));
        assert!(!preview_link_has_headroom(android, Some(&bluetooth::AdbLink::Pan("bnep0".into())), true));
        assert!(!preview_link_has_headroom(android, Some(&bluetooth::AdbLink::Unknown), true));
        assert!(!preview_link_has_headroom("adb-pad._adb-tls-connect._tcp", None, true));
        assert!(!preview_link_has_headroom(android, Some(&bluetooth::AdbLink::NonPan), false));
    }

    #[test]
    fn camera_sync_excludes_pan_and_unconfirmed_adb_links() {
        use bluetooth::AdbLink::{NonPan, Pan, Unknown};

        let usb = ready_adb_device("PAD device usb:5-2.2 transport_id:7").unwrap();
        let ambiguous_usb = ready_adb_device("PAD device usb:5-2 usb:5-3 transport_id:7").unwrap();
        let unknown = ready_adb_device("PAD device transport_id:7").unwrap();
        let usb_without_id = ready_adb_device("PAD device usb:5-2.2").unwrap();
        let wlan = ready_adb_device("192.0.2.2:5555 device transport_id:14").unwrap();
        let no_id = ready_adb_device("192.0.2.2:5555 device").unwrap();
        assert!(CameraSyncBinding::from_device(&usb, None, 0).is_some());
        assert!(CameraSyncBinding::from_device(&ambiguous_usb, None, 0).is_none());
        assert!(CameraSyncBinding::from_device(&unknown, None, 0).is_none());
        assert!(CameraSyncBinding::from_device(&usb_without_id, None, 0).is_none());
        assert!(CameraSyncBinding::from_device(&wlan, Some(&NonPan), 0).is_some());
        assert!(CameraSyncBinding::from_device(&no_id, Some(&NonPan), 0).is_none());
        assert!(CameraSyncBinding::from_device(&wlan, Some(&Pan("bnep0".into())), 0).is_none());
        assert!(CameraSyncBinding::from_device(&wlan, Some(&Unknown), 0).is_none());
        assert!(CameraSyncBinding::from_device(&wlan, None, 0).is_none());

        let endpoint = "192.0.2.3:5555".to_owned();
        let hardware = HashMap::from([(endpoint.clone(), "PAD".into())]);
        let links = HashMap::from([(endpoint, Pan("bnep0".into()))]);
        assert!(has_camera_pan_alias("PAD", &hardware, &links));
        assert!(!has_camera_pan_alias("OTHER", &hardware, &links));
    }

    const CAMERA_SYNC_REVERSE: &str = "UsbFfs tcp:8890 tcp:8900\nUsbFfs tcp:8891 tcp:8901\n";

    #[tokio::test]
    async fn camera_sync_binding_revokes_old_socket_on_same_serial_same_list_handoff() {
        use tablet_media::camera_sync_route_current;

        let old = "PAD device usb:5-2.2 transport_id:7";
        let changed_id = "PAD device usb:5-2.2 transport_id:8";
        let changed_path = "PAD device usb:5-2.3 transport_id:8";
        let (tracked, update) = adb_server::TrackedDevices::fixture(old.as_bytes());
        let candidate = |rows| CameraSyncRoute {
            binding: CameraSyncBinding::from_device(&ready_adb_device(rows).unwrap(), None, 0).unwrap(),
            tracked: tracked.clone(),
        };
        let (route, mut old_socket) = watch::channel(None);
        assert!(!camera_sync_route_current(None));
        assert!(!camera_sync_route_current(Some(&old_socket)));
        candidate(old).confirm_after(&route, async { Ok(Some(CAMERA_SYNC_REVERSE.into())) }, 8900, 8901).await;
        let _ = old_socket.borrow_and_update();
        assert!(camera_sync_route_current(Some(&old_socket)));

        update(0, changed_id.as_bytes());
        // The socket sees the tracker change before the slot owner polls again.
        assert!(!camera_sync_route_current(Some(&old_socket)));
        let replacement = candidate(changed_id);
        revoke_camera_sync_route(&route, Some(&replacement.binding));
        assert!(route.borrow().is_none());
        replacement.confirm_after(&route, async { Ok(Some(CAMERA_SYNC_REVERSE.into())) }, 8900, 8901).await;
        assert!(!camera_sync_route_current(Some(&old_socket)));
        let new_socket = route.subscribe();
        assert!(camera_sync_route_current(Some(&new_socket)));

        update(0, changed_path.as_bytes());
        assert!(!camera_sync_route_current(Some(&new_socket)));
    }

    #[tokio::test]
    async fn camera_sync_drops_stale_proof_across_server_epoch_even_with_reused_id() {
        let rows = "PAD device usb:5-2.2 transport_id:7";
        let device = ready_adb_device(rows).unwrap();
        let (tracked, update) = adb_server::TrackedDevices::fixture(rows.as_bytes());
        let candidate = |generation| CameraSyncRoute {
            binding: CameraSyncBinding::from_device(&device, None, generation).unwrap(),
            tracked: tracked.clone(),
        };
        let (route, _) = watch::channel(None);

        assert!(camera_sync_needs_background_proof("auto", &route));
        assert!(camera_sync_needs_background_proof("wifi", &route));
        assert!(!camera_sync_needs_background_proof("usb", &route));

        let old = candidate(0);
        assert!(old.is_current());
        // A restart while the checked reverse query was outstanding may reuse
        // the same transport ID, path and serial.
        old.confirm_after(&route, async {
            tokio::task::yield_now().await;
            update(1, rows.as_bytes());
            Ok(Some(CAMERA_SYNC_REVERSE.into()))
        }, 8900, 8901).await;
        assert!(route.borrow().is_none());

        candidate(1).confirm_after(&route, async { Ok(Some("UsbFfs tcp:8890 tcp:8900\n".into())) }, 8900, 8901).await;
        assert!(route.borrow().is_none());
        candidate(1).confirm_after(&route, std::future::pending(), 8900, 8901).await;
        assert!(route.borrow().is_none());
        candidate(1).confirm_after(&route, async { Ok(Some(CAMERA_SYNC_REVERSE.into())) }, 8900, 8901).await;
        let socket = route.subscribe();
        assert!(tablet_media::camera_sync_route_current(Some(&socket)));
        assert!(!camera_sync_needs_background_proof("auto", &route));
        drop(update);
        assert!(!tablet_media::camera_sync_route_current(Some(&socket)));
    }

    #[test]
    fn speaker_buffer_hint_requires_a_confirmed_local_network_transport() {
        use bluetooth::AdbLink::{NonPan, Pan, Unknown};

        let network = "192.0.2.1:5555";
        let pan = Pan("bnep0".into());
        assert_eq!(speaker_route_for(network, Some(&NonPan), true, Some(1)), SpeakerRoute::ConfirmedNetwork);
        assert_eq!(speaker_route_for(network, Some(&pan), true, Some(1)), SpeakerRoute::BluetoothPan);
        assert_eq!(speaker_route_for(network, Some(&Unknown), true, Some(1)), SpeakerRoute::Unspecified);
        assert_eq!(speaker_route_for(network, None, true, Some(1)), SpeakerRoute::Unspecified);
        assert_eq!(speaker_route_for(network, Some(&NonPan), true, None), SpeakerRoute::Unspecified);
        assert_eq!(speaker_route_for(network, Some(&NonPan), false, Some(1)), SpeakerRoute::Unspecified);
        assert_eq!(speaker_route_for("wired-tablet", None, true, Some(1)), SpeakerRoute::Unspecified);
    }

    #[test]
    fn pan_replaces_only_the_same_tablets_wifi_connection() {
        let wifi = "adb-pad._adb-tls-connect._tcp";
        let pan = "192.0.2.2:4242";
        let ids = std::collections::HashMap::from([
            (wifi.to_owned(), "pad".to_owned()),
            (pan.to_owned(), "pad".to_owned()),
        ]);
        let routes = std::collections::HashMap::from([(pan.to_owned(), bluetooth::AdbLink::Pan("bnep0".into()))]);
        let devices = [wifi, "other", pan].map(str::to_owned).into();
        assert_eq!(dedupe_by_hardware(devices, &ids, &routes, None), [pan, "other"]);
        let devices = ["pad", wifi, "other", pan].map(str::to_owned).into();
        assert_eq!(dedupe_by_hardware(devices, &ids, &routes, None), ["pad", "other"]);
    }

    #[test]
    fn confirmed_local_network_route_replaces_only_the_same_mirrors_unclassified_alias() {
        let alias = "adb-pad._adb-tls-connect._tcp";
        let wlan = "192.0.2.2:4242";
        let pan = "192.0.2.3:4242";
        let ids = [(alias, "pad"), (wlan, "pad"), (pan, "pad")]
            .map(|(serial, hardware)| (serial.into(), hardware.into())).into();
        let routes = [
            (wlan.into(), bluetooth::AdbLink::NonPan),
            (pan.into(), bluetooth::AdbLink::Pan("bnep0".into())),
        ].into();
        let mirrors = [("pad".into(), "source".into())].into();
        let attached = [alias, "other", wlan].map(str::to_owned).to_vec();
        assert_eq!(dedupe_by_hardware(attached.clone(), &ids, &routes, Some(&mirrors)), [wlan, "other"]);
        assert_eq!(dedupe_by_hardware(attached.clone(), &ids, &routes, None), [alias, "other"]);
        assert_eq!(dedupe_by_hardware(attached, &ids, &routes, Some(&HashMap::new())), [alias, "other"]);
        let attached = [alias, "other", wlan, pan].map(str::to_owned).to_vec();
        assert_eq!(dedupe_by_hardware(attached, &ids, &routes, Some(&mirrors)), [pan, "other"]);
        let attached = ["pad", alias, "other", wlan].map(str::to_owned).to_vec();
        assert_eq!(dedupe_by_hardware(attached, &ids, &routes, Some(&mirrors)), ["pad", "other"]);
    }

    #[test]
    fn different_tablets_and_unresolved_entries_are_kept() {
        let devices = vec![
            "AAA".to_string(),
            "BBB".to_string(),
            "192.168.1.20:5555".to_string(),
            "192.168.1.21:5555".to_string(),
        ];
        let ids = std::collections::HashMap::from([(
            "192.168.1.20:5555".to_string(),
            "CCC".to_string(),
        )]);
        assert_eq!(dedupe_by_hardware(devices.clone(), &ids, &Default::default(), None), devices);
    }

    #[test]
    fn transport_setting_filters_the_list() {
        let devices = vec!["AAA".to_string(), "10.0.0.2:5555".to_string()];
        assert_eq!(filter_by_transport(devices.clone(), "usb"), vec!["AAA".to_string()]);
        assert_eq!(filter_by_transport(devices.clone(), "wifi"), vec!["10.0.0.2:5555".to_string()]);
        assert_eq!(filter_by_transport(devices.clone(), "auto"), devices);
        assert_eq!(transport_of("R52WA0A0KED"), Transport::Usb);
        assert_eq!(transport_of("adb-X-y._adb-tls-connect._tcp"), Transport::Network);
    }
}
