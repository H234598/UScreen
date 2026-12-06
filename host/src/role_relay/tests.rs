use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TEST_WAIT: Duration = Duration::from_secs(3);

struct Destinations(DirectListeners);

impl Destinations {
    async fn bind() -> Result<Self> {
        Ok(Self(DirectListeners::bind(0, 0).await?))
    }

    fn lease(&self) -> Result<RoleTargets> {
        RoleTargets::from_listeners(&self.0.video, &self.0.input)
    }

    async fn accept(&self) -> Result<(TcpStream, TcpStream)> {
        let ((video, _), (control, _)) = timeout(TEST_WAIT, async {
            tokio::try_join!(self.0.video.accept(), self.0.input.accept())
        }).await??;
        Ok((video, control))
    }

    async fn expect_probe(&self) -> Result<()> {
        let (mut video, mut control) = self.accept().await?;
        closed(&mut video).await?;
        closed(&mut control).await
    }
}

struct Link {
    client: TcpStream,
    destination: TcpStream,
}

impl Link {
    async fn exchange(&mut self, message: &[u8]) -> Result<()> {
        timeout(TEST_WAIT, async {
            self.client.write_all(message).await?;
            let mut observed = vec![0; message.len()];
            self.destination.read_exact(&mut observed).await?;
            assert_eq!(observed, message);
            self.destination.write_all(message).await?;
            self.client.read_exact(&mut observed).await?;
            assert_eq!(observed, message);
            Ok(())
        }).await?
    }

    async fn closed(&mut self) -> Result<()> {
        closed(&mut self.client).await?;
        closed(&mut self.destination).await
    }
}

async fn closed(socket: &mut TcpStream) -> Result<()> {
    let result = timeout(TEST_WAIT, socket.read(&mut [0])).await?;
    assert!(matches!(result, Ok(0)) || result.is_err_and(|error| error.kind() == std::io::ErrorKind::ConnectionReset));
    Ok(())
}

async fn open_pair(relay: &RoleRelay, destination: &Destinations) -> Result<(Link, Link)> {
    let ports = relay.ports();
    let (video, control) = tokio::try_join!(
        TcpStream::connect((Ipv4Addr::LOCALHOST, ports.video)),
        TcpStream::connect((Ipv4Addr::LOCALHOST, ports.control)),
    )?;
    let (video_destination, control_destination) = destination.accept().await?;
    Ok((Link { client: video, destination: video_destination },
        Link { client: control, destination: control_destination }))
}

async fn start(destination: &Destinations) -> Result<(RoleRelay, watch::Sender<bool>)> {
    let (stop, shutdown) = watch::channel(false);
    let relay = RoleRelay::start(DirectListeners::bind(0, 0).await?, destination.lease()?, shutdown).await?;
    destination.expect_probe().await?;
    Ok((relay, stop))
}

async fn prepare(relay: &RoleRelay, destination: &Destinations) -> Result<PreparedPair> {
    let prepared = relay.prepare(relay.revision(), destination.lease()?).await?;
    destination.expect_probe().await?;
    Ok(prepared)
}

#[tokio::test]
async fn both_roles_use_the_same_ingress_and_retire_old_sessions_only_after_commit() -> Result<()> {
    let mirror = Destinations::bind().await?;
    let extended = Destinations::bind().await?;
    let (mut relay, _stop) = start(&mirror).await?;
    let ports = relay.ports();
    assert_eq!(crate::reverse_ports(ports.video, ports.control), [(8890, ports.video), (8891, ports.control)]);
    let (mut old_video, mut old_control) = open_pair(&relay, &mirror).await?;
    old_video.exchange(b"mirror-video").await?;
    old_control.exchange(b"mirror-input-and-speaker").await?;
    let old_peer = RoleControlPeer::at_backend(&old_control.destination)?;
    assert!(relay.owns_control_peer(old_peer));
    let (_direct, (direct_backend, _)) = tokio::try_join!(
        TcpStream::connect(mirror.0.input.local_addr()?),
        mirror.0.input.accept(),
    )?;
    // The existing listener can still accept a direct connection during
    // rollback custody. Only a peer routed by this relay proves the handoff.
    assert!(!relay.owns_control_peer(RoleControlPeer::at_backend(&direct_backend)?));
    assert!(!relay.owns_control_peer(RoleControlPeer { backend: extended.0.input.local_addr()?, ..old_peer }));

    let original = relay.revision();
    let staged = prepare(&relay, &extended).await?;
    old_video.exchange(b"video-during-prepare").await?;
    old_control.exchange(b"control-during-prepare").await?;
    assert!(relay.publish_if_current(staged, || anyhow::bail!("durable actor commit failed")).is_err());
    assert_eq!(relay.revision(), original);
    old_video.exchange(b"video-after-actor-failure").await?;
    old_control.exchange(b"control-after-actor-failure").await?;

    let staged = prepare(&relay, &extended).await?;
    let committed = relay.publish_if_current(staged, || Ok(()))?;
    assert_ne!(committed, original);
    assert_eq!(relay.ports(), ports);
    assert!(!relay.owns_control_peer(old_peer));
    old_video.closed().await?;
    old_control.closed().await?;
    let (mut video, mut control) = open_pair(&relay, &extended).await?;
    video.exchange(b"extended-video").await?;
    control.exchange(b"extended-input-and-speaker").await?;
    assert!(relay.owns_control_peer(RoleControlPeer::at_backend(&control.destination)?));

    let staged = prepare(&relay, &mirror).await?;
    relay.publish_if_current(staged, || Ok(()))?;
    video.closed().await?;
    control.closed().await?;
    assert_eq!(relay.ports(), ports);
    let (mut video, mut control) = open_pair(&relay, &mirror).await?;
    video.exchange(b"mirror-video-restored").await?;
    control.exchange(b"mirror-input-and-speaker-restored").await?;
    Ok(())
}

#[tokio::test]
async fn a_discarded_or_aba_preparation_cannot_affect_a_sibling_relay() -> Result<()> {
    let mirror = Destinations::bind().await?;
    let extended = Destinations::bind().await?;
    let sibling_targets = Destinations::bind().await?;
    let (mut relay, _stop) = start(&mirror).await?;
    let (mut sibling, _sibling_stop) = start(&sibling_targets).await?;
    let sibling_revision = sibling.revision();
    let (mut sibling_video, mut sibling_control) = open_pair(&sibling, &sibling_targets).await?;

    let staged = prepare(&relay, &extended).await?;
    assert!(sibling.publish_if_current(staged, || panic!("foreign relay gained actor authority")).is_err());
    drop(prepare(&relay, &extended).await?);
    let stale = prepare(&relay, &extended).await?;
    let staged = prepare(&relay, &extended).await?;
    relay.publish_if_current(staged, || Ok(()))?;
    let staged = prepare(&relay, &mirror).await?;
    relay.publish_if_current(staged, || Ok(()))?;
    assert!(relay.publish_if_current(stale, || panic!("stale revision gained actor authority")).is_err());
    assert_eq!(sibling.revision(), sibling_revision);
    sibling_video.exchange(b"unrelated-video-unchanged").await?;
    sibling_control.exchange(b"unrelated-input-and-speaker-unchanged").await?;
    let (mut video, mut control) = open_pair(&relay, &mirror).await?;
    video.exchange(b"current-video-after-aba").await?;
    control.exchange(b"current-control-after-aba").await?;
    Ok(())
}

#[tokio::test]
async fn a_lost_target_listener_rejects_both_before_and_after_staging() -> Result<()> {
    let original = Destinations::bind().await?;
    let next = Destinations::bind().await?;
    let (mut relay, _stop) = start(&original).await?;
    let (mut video, mut control) = open_pair(&relay, &original).await?;
    let staged = prepare(&relay, &next).await?;
    let revision = relay.revision();
    // Revoke this test listener itself despite the staged descriptor copy.
    let result = unsafe { libc::shutdown(next.0.input.as_raw_fd(), libc::SHUT_RDWR) };
    assert_eq!(result, 0);
    assert!(relay.publish_if_current(staged, || panic!("partial target gained actor authority")).is_err());
    assert!(next.lease().is_err());
    assert_eq!(relay.revision(), revision);
    video.exchange(b"video-after-lost-target").await?;
    control.exchange(b"control-after-lost-target").await?;
    Ok(())
}

#[tokio::test]
async fn shutdown_rejects_a_staged_commit_and_closes_both_lanes() -> Result<()> {
    let original = Destinations::bind().await?;
    let next = Destinations::bind().await?;
    let (mut relay, stop) = start(&original).await?;
    let (mut video, mut control) = open_pair(&relay, &original).await?;
    let staged = prepare(&relay, &next).await?;
    let revision = relay.revision();
    stop.send_replace(true);
    assert!(relay.publish_if_current(staged, || panic!("shutting-down relay gained actor authority")).is_err());
    assert_eq!(relay.revision(), revision);
    video.closed().await?;
    control.closed().await?;
    Ok(())
}

#[tokio::test]
async fn inherited_ingress_validates_orientation_and_preserves_both_ports() -> Result<()> {
    let destination = Destinations::bind().await?;
    let (relay, _stop) = start(&destination).await?;
    let ports = relay.ports();
    let [video, control] = relay.duplicate_ingress()?;
    assert!(RoleRelay::adopt_ingress(ports, [control, video]).is_err());
    let pair = relay.duplicate_ingress()?;
    let (mut video, mut control) = open_pair(&relay, &destination).await?;
    video.exchange(b"old-owner-video").await?;
    control.exchange(b"old-owner-control").await?;
    relay.stop().await;
    video.closed().await?;
    control.closed().await?;

    let ingress = RoleRelay::adopt_ingress(ports, pair)?;
    let (_stop, shutdown) = watch::channel(false);
    let adopted = RoleRelay::start(ingress, destination.lease()?, shutdown).await?;
    destination.expect_probe().await?;
    assert_eq!(adopted.ports(), ports);
    let (mut video, mut control) = open_pair(&adopted, &destination).await?;
    video.exchange(b"inherited-video").await?;
    control.exchange(b"inherited-control").await?;
    Ok(())
}

#[tokio::test]
async fn requires_exclusively_owned_loopback_listeners_and_rejects_recursion() -> Result<()> {
    let destination = Destinations::bind().await?;
    let wildcard = TcpListener::bind((Ipv4Addr::UNSPECIFIED, 0)).await?;
    assert!(RoleTargets::from_listeners(&wildcard, &destination.0.input).is_err());
    let shared = tokio::net::TcpSocket::new_v4()?;
    shared.set_reuseport(true)?;
    shared.bind((Ipv4Addr::LOCALHOST, 0).into())?;
    let shared = shared.listen(1)?;
    assert!(RoleTargets::from_listeners(&shared, &destination.0.input).is_err());
    let ingress = DirectListeners::bind(0, 0).await?;
    let recursive = RoleTargets::from_listeners(&ingress.video, &destination.0.input)?;
    let (_stop, shutdown) = watch::channel(false);
    assert!(RoleRelay::start(ingress, recursive, shutdown).await.is_err());
    Ok(())
}
