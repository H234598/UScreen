//! Stable per-tablet loopback ingress for the ADB owner's role transaction.
use super::{DirectListeners, input::RoleControlPeer};
use anyhow::{ensure, Context, Result};
use std::{
    collections::HashMap,
    net::{Ipv4Addr, SocketAddr},
    os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const OPEN_TIMEOUT: Duration = Duration::from_secs(3);
const VIDEO_CONNECTION_LIMIT: usize = 4;
// Allow overlapping control, camera, microphone and speaker sessions.
const CONTROL_CONNECTION_LIMIT: usize = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct RolePorts {
    pub video: u16,
    pub control: u16,
}

impl RolePorts {
    fn from_listeners(video: &TcpListener, control: &TcpListener) -> Result<Self> {
        let pair = Self {
            video: loopback_port(video.local_addr()?)?,
            control: loopback_port(control.local_addr()?)?,
        };
        verify_listener(video.as_fd())?;
        verify_listener(control.as_fd())?;
        ensure!(pair.video != pair.control, "Role listeners must have distinct ports");
        Ok(pair)
    }

    fn overlaps(self, other: Self) -> bool {
        [self.video, self.control]
            .iter()
            .any(|port| [other.video, other.control].contains(port))
    }
}

fn loopback_port(address: SocketAddr) -> Result<u16> {
    ensure!(
        address.ip() == Ipv4Addr::LOCALHOST && address.port() != 0,
        "Role listeners must be bound to IPv4 localhost"
    );
    Ok(address.port())
}

fn verify_listener(fd: BorrowedFd<'_>) -> Result<()> {
    let option = |name| -> Result<i32> {
        let mut value = 0i32;
        let mut length = std::mem::size_of_val(&value) as libc::socklen_t;
        // getsockopt only writes into the supplied integer and length.
        let result = unsafe {
            libc::getsockopt(
                fd.as_raw_fd(),
                libc::SOL_SOCKET,
                name,
                (&mut value as *mut i32).cast(),
                &mut length,
            )
        };
        if result != 0 {
            return Err(std::io::Error::last_os_error()).context("Inspect role listener");
        }
        ensure!(
            length as usize == std::mem::size_of_val(&value),
            "Invalid role listener socket option"
        );
        Ok(value)
    };
    ensure!(
        option(libc::SO_PROTOCOL)? == libc::IPPROTO_TCP && option(libc::SO_ACCEPTCONN)? == 1,
        "Role endpoint is not a listening TCP socket"
    );
    ensure!(option(libc::SO_REUSEPORT)? == 0, "Role listener must exclusively own its port");
    Ok(())
}

struct TargetListeners {
    ports: RolePorts,
    // Keep these particular listeners bound throughout staging and forwarding.
    // A replacement process cannot take either port between probe and publish.
    descriptors: [OwnedFd; 2],
}

#[derive(Clone)]
pub(super) struct RoleTargets(Arc<TargetListeners>);

impl RoleTargets {
    pub(super) fn video_port(&self) -> u16 { self.0.ports.video }

    pub(super) fn from_listeners(video: &TcpListener, control: &TcpListener) -> Result<Self> {
        let ports = RolePorts::from_listeners(video, control)?;
        let descriptors = [
            video.as_fd().try_clone_to_owned()?,
            control.as_fd().try_clone_to_owned()?,
        ];
        Ok(Self(Arc::new(TargetListeners { ports, descriptors })))
    }

    fn verify(&self) -> Result<()> {
        for descriptor in &self.0.descriptors {
            verify_listener(descriptor.as_fd())?;
        }
        Ok(())
    }

    /// Transport readiness only. The actor owns the slot, layout, capture and
    /// role credentials. An empty probe never creates an authenticated session.
    async fn probe(&self) -> Result<()> {
        self.verify()?;
        timeout(OPEN_TIMEOUT, async {
            tokio::try_join!(
                TcpStream::connect((Ipv4Addr::LOCALHOST, self.0.ports.video)),
                TcpStream::connect((Ipv4Addr::LOCALHOST, self.0.ports.control)),
            )
        })
        .await
        .context("Role listeners did not become reachable")?
        .context("Connect to both role listeners")?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct PairRevision(u64);

#[derive(Clone)]
struct Route {
    revision: PairRevision,
    targets: RoleTargets,
}

pub(super) struct PreparedPair {
    relay: Arc<()>,
    expected: PairRevision,
    targets: RoleTargets,
}

impl PreparedPair {
    pub(super) fn destination_video_port(&self) -> u16 {
        self.targets.0.ports.video
    }
}

pub(super) struct RoleRelay {
    identity: Arc<()>,
    ingress: Arc<DirectListeners>,
    ports: RolePorts,
    route: watch::Sender<Route>,
    shutdown: watch::Receiver<bool>,
    task: JoinHandle<()>,
    control_peers: Arc<ControlPeers>,
}

type ControlPeers = Mutex<HashMap<RoleControlPeer, PairRevision>>;

struct LiveControlPeer<'a> {
    peers: &'a ControlPeers,
    socket: RoleControlPeer,
}

impl Drop for LiveControlPeer<'_> {
    fn drop(&mut self) {
        if let Ok(mut peers) = self.peers.lock() { peers.remove(&self.socket); }
    }
}

impl RoleRelay {
    /// Start the single ingress pair with the actor's already-committed role.
    pub(super) async fn start(
        ingress: DirectListeners,
        initial: RoleTargets,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Self> {
        let ports = RolePorts::from_listeners(&ingress.video, &ingress.input)?;
        ensure!(!ports.overlaps(initial.0.ports), "Role ingress cannot also be its destination");
        initial.probe().await?;
        ensure!(!*shutdown.borrow() && shutdown.has_changed().is_ok(), "Role relay is shutting down");

        let ingress = Arc::new(ingress);
        let (route, routes) = watch::channel(Route { revision: PairRevision(0), targets: initial });
        let listeners = ingress.clone();
        let stop = shutdown.clone();
        let control_peers = Arc::new(ControlPeers::default());
        let observed_peers = control_peers.clone();
        let task = tokio::spawn(async move {
            if let Err(error) = tokio::try_join!(
                serve(&listeners.video, routes.clone(), stop.clone(), Lane::Video, None),
                serve(&listeners.input, routes, stop, Lane::Control, Some(observed_peers)),
            ) {
                tracing::warn!(%error, "Role relay stopped");
            }
        });
        Ok(Self { identity: Arc::new(()), ingress, ports, route, shutdown, task, control_peers })
    }

    pub(super) fn owns_control_peer(&self, peer: RoleControlPeer) -> bool {
        self.control_peers.lock().is_ok_and(|peers| peers.get(&peer) == Some(&self.revision()))
    }

    pub(super) fn owns_control(&self, lease: &super::input::RoleControlLease) -> bool {
        lease.current() && lease.peer().is_some_and(|peer| self.owns_control_peer(peer))
    }

    /// The caller uses these same two host ports in its normal ADB reverse
    /// pair. Publishing a role does not change either reverse mapping.
    pub(super) fn ports(&self) -> RolePorts {
        self.ports
    }

    pub(super) fn revision(&self) -> PairRevision {
        self.route.borrow().revision
    }

    fn check(&self, expected: PairRevision) -> Result<()> {
        ensure!(
            !*self.shutdown.borrow() && self.shutdown.has_changed().is_ok() && !self.route.is_closed(),
            "Role relay is shutting down"
        );
        ensure!(self.revision() == expected, "Role route revision changed");
        Ok(())
    }

    pub(super) async fn prepare(
        &self,
        expected: PairRevision,
        targets: RoleTargets,
    ) -> Result<PreparedPair> {
        self.check(expected)?;
        ensure!(!self.ports.overlaps(targets.0.ports), "Role ingress cannot also be its destination");
        targets.probe().await?;
        self.check(expected)?;
        Ok(PreparedPair { relay: self.identity.clone(), expected, targets })
    }

    /// The ADB actor holds this relay exclusively and serializes its slot/CRTC,
    /// owner, checkpoint and shutdown checks. If its commit succeeds, a single
    /// publication switches both lanes and wakes the retiring connections.
    pub(super) fn publish_if_current(
        &mut self,
        prepared: PreparedPair,
        finalize: impl FnOnce() -> Result<()>,
    ) -> Result<PairRevision> {
        ensure!(
            Arc::ptr_eq(&self.identity, &prepared.relay),
            "Prepared route belongs to another role relay"
        );
        self.check(prepared.expected)?;
        prepared.targets.verify()?;
        let next = PairRevision(prepared.expected.0.checked_add(1).context("Role route revision exhausted")?);
        finalize()?;
        self.route.send_replace(Route { revision: next, targets: prepared.targets });
        Ok(next)
    }

    /// Use the normal daemon admission/handover before exporting these two
    /// descriptors. The recipient validates them against the recorded ports.
    pub(super) fn duplicate_ingress(&self) -> Result<[OwnedFd; 2]> {
        Ok([
            self.ingress.video.as_fd().try_clone_to_owned()?,
            self.ingress.input.as_fd().try_clone_to_owned()?,
        ])
    }

    pub(super) fn adopt_ingress(expected: RolePorts, [video, control]: [OwnedFd; 2]) -> Result<DirectListeners> {
        let adopt = |fd: OwnedFd, expected_port: u16| -> Result<TcpListener> {
            verify_listener(fd.as_fd())?;
            let listener = std::net::TcpListener::from(fd);
            ensure!(loopback_port(listener.local_addr()?)? == expected_port, "Inherited role listener port changed");
            listener.set_nonblocking(true)?;
            Ok(TcpListener::from_std(listener)?)
        };
        ensure!(expected.video != expected.control, "Inherited role listeners use the same port");
        Ok(DirectListeners {
            video: adopt(video, expected.video)?,
            input: adopt(control, expected.control)?,
        })
    }

    pub(super) async fn stop(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }
}

impl Drop for RoleRelay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone, Copy)]
enum Lane {
    Video,
    Control,
}

impl Lane {
    fn port(self, ports: RolePorts) -> u16 {
        match self {
            Self::Video => ports.video,
            Self::Control => ports.control,
        }
    }

    fn connection_limit(self) -> usize {
        match self {
            Self::Video => VIDEO_CONNECTION_LIMIT,
            Self::Control => CONTROL_CONNECTION_LIMIT,
        }
    }
}

async fn serve(
    listener: &TcpListener,
    route: watch::Receiver<Route>,
    mut shutdown: watch::Receiver<bool>,
    lane: Lane,
    peers: Option<Arc<ControlPeers>>,
) -> Result<()> {
    let mut connections = JoinSet::new();
    loop {
        let client = tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => return Ok(()),
            _ = connections.join_next(), if !connections.is_empty() => continue,
            connection = listener.accept(), if connections.len() < lane.connection_limit() => connection?.0,
        };
        let current = route.borrow().clone();
        let revision = current.revision;
        let mut changes = route.clone();
        let peers = peers.clone();
        connections.spawn(async move {
            tokio::select! {
                biased;
                _ = changes.wait_for(|next| next.revision != revision) => {},
                result = forward(client, current, lane, peers.as_deref()) => {
                    if let Err(error) = result {
                        tracing::debug!(%error, "Role relay connection ended");
                    }
                },
            }
        });
    }
}

async fn forward(mut client: TcpStream, route: Route, lane: Lane, peers: Option<&ControlPeers>) -> Result<()> {
    let port = lane.port(route.targets.0.ports);
    let mut target = timeout(OPEN_TIMEOUT, TcpStream::connect((Ipv4Addr::LOCALHOST, port))).await??;
    client.set_nodelay(true)?;
    target.set_nodelay(true)?;
    let _peer = if let Some(peers) = peers {
        let socket = RoleControlPeer::at_relay(&target)?;
        peers.lock().map_err(|_| anyhow::anyhow!("Role relay control peer lock failed"))?
            .insert(socket, route.revision);
        Some(LiveControlPeer { peers, socket })
    } else {
        None
    };
    // Existing video/input/media listeners authenticate their own protocols.
    tokio::io::copy_bidirectional(&mut client, &mut target).await?;
    Ok(())
}

#[cfg(test)]
mod tests;
