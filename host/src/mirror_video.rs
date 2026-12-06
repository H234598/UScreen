use anyhow::Result;
use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

const CONNECTION_LIMIT: usize = 4;
const OPEN_TIMEOUT: Duration = Duration::from_secs(3);
const CLIENT_TO_SOURCE_BUFFER_BYTES: usize = 8 * 1024;
const SOURCE_TO_CLIENT_BUFFER_BYTES: usize = 16 * 1024;

pub struct MirrorVideoRelay {
    pub port: u16,
    route: watch::Sender<Route>,
}

#[derive(Clone, Default)]
struct Route {
    destination: Option<Destination>,
    epoch: u64,
}

#[derive(Clone)]
pub struct Destination {
    port: u16,
    connected: Arc<AtomicUsize>,
}

impl Destination {
    pub fn connected(&self) -> bool {
        self.connected.load(Ordering::Acquire) > 0
    }
}

struct LiveConnection(Arc<AtomicUsize>);

impl Drop for LiveConnection {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

impl MirrorVideoRelay {
    pub fn start(listener: TcpListener, token: String, shutdown: watch::Receiver<bool>) -> Result<Self> {
        let address = listener.local_addr()?;
        anyhow::ensure!(address.ip().is_loopback(), "mirror video relay must listen on loopback");
        let port = address.port();
        let (route, routes) = watch::channel(Route::default());
        tokio::spawn(async move {
            if let Err(error) = serve(listener, token.into(), routes, shutdown).await {
                tracing::warn!(port, "Mirror video relay stopped: {error:#}");
            }
        });
        Ok(Self { port, route })
    }

    pub fn select(&self, port: u16) -> Destination {
        let destination = Destination { port, connected: Arc::default() };
        self.route.send_modify(|route| route.destination = Some(destination.clone()));
        destination
    }

    pub fn is_selected(&self, port: u16) -> bool {
        self.selected_port() == Some(port)
    }

    pub fn selected_port(&self) -> Option<u16> {
        self.route.borrow().destination.as_ref().map(|target| target.port)
    }

    pub fn available(&self) -> bool {
        !self.route.is_closed()
    }

    pub fn clear(&self) {
        self.route.send_if_modified(|route| {
            if route.destination.take().is_none() {
                return false;
            }
            route.epoch = route.epoch.wrapping_add(1);
            true
        });
    }
}

async fn serve(
    listener: TcpListener,
    token: Arc<str>,
    route: watch::Receiver<Route>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut connections = JoinSet::new();
    loop {
        let socket = tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => return Ok(()),
            _ = connections.join_next(), if !connections.is_empty() => continue,
            socket = listener.accept() => socket?.0,
        };
        let current = route.borrow().clone();
        let Some(destination) = current.destination else { continue };
        if connections.len() >= CONNECTION_LIMIT {
            continue;
        }
        let mut changes = route.clone();
        let token = token.clone();
        connections.spawn(async move {
            tokio::select! {
                biased;
                _ = changes.wait_for(|next| next.epoch != current.epoch) => {},
                result = forward(socket, destination, &token) => {
                    if let Err(error) = result {
                        tracing::debug!("Mirror video relay connection ended: {error:#}");
                    }
                },
            }
        });
    }
}

async fn forward(mut client: TcpStream, destination: Destination, token: &str) -> Result<()> {
    let mut source = tokio::time::timeout(OPEN_TIMEOUT, async {
        let mut credential = [0; 64];
        client.read_exact(&mut credential).await?;
        anyhow::ensure!(
            crate::runtime::token_matches(token, std::str::from_utf8(&credential).unwrap_or("")),
            "invalid mirror video credential",
        );
        client.set_nodelay(true)?;
        let mut source = TcpStream::connect((Ipv4Addr::LOCALHOST, destination.port)).await?;
        source.set_nodelay(true)?;
        source.write_all(&credential).await?;
        Ok::<_, anyhow::Error>(source)
    }).await??;
    destination.connected.fetch_add(1, Ordering::Release);
    let _connection = LiveConnection(destination.connected);
    // Let a ready preview frame fit in a single copy to legacy ADB. Splitting
    // it at 8 KiB can cost another ADB acknowledgement on a congested PAN.
    tokio::io::copy_bidirectional_with_sizes(
        &mut client,
        &mut source,
        CLIENT_TO_SOURCE_BUFFER_BYTES,
        SOURCE_TO_CLIENT_BUFFER_BYTES,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn relay_authenticates_and_keeps_each_connection_on_its_selected_source() {
        tokio::time::timeout(Duration::from_secs(2), async {
            let first = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let second = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
            let (_stop, shutdown) = watch::channel(false);
            let token = "a".repeat(64);
            let relay = MirrorVideoRelay::start(listener, token.clone(), shutdown).unwrap();
            let first_route = relay.select(first.local_addr().unwrap().port());
            assert!(relay.is_selected(first.local_addr().unwrap().port()));
            let mut denied = TcpStream::connect((Ipv4Addr::LOCALHOST, relay.port)).await.unwrap();
            denied.write_all(&[b'b'; 64]).await.unwrap();
            assert_eq!(denied.read(&mut [0]).await.unwrap(), 0);
            assert!(!first_route.connected());

            let mut old = TcpStream::connect((Ipv4Addr::LOCALHOST, relay.port)).await.unwrap();
            old.write_all(token.as_bytes()).await.unwrap();
            let (mut original, _) = first.accept().await.unwrap();
            let mut credential = [0; 64];
            original.read_exact(&mut credential).await.unwrap();
            assert_eq!(credential, token.as_bytes());
            assert!(first_route.connected());

            let new_route = relay.select(second.local_addr().unwrap().port());
            assert!(!new_route.connected());
            let frame = [0xa5; 11_488];
            original.write_all(&frame).await.unwrap();
            let mut received = [0; 11_488];
            old.read_exact(&mut received).await.unwrap();
            assert_eq!(received, frame);
            let mut new = TcpStream::connect((Ipv4Addr::LOCALHOST, relay.port)).await.unwrap();
            new.write_all(token.as_bytes()).await.unwrap();
            let (mut current, _) = second.accept().await.unwrap();
            current.read_exact(&mut credential).await.unwrap();
            current.write_all(b"b").await.unwrap();
            assert_eq!(new.read_u8().await.unwrap(), b'b');
            assert!(new_route.connected());

            relay.clear();
            assert!(!relay.is_selected(second.local_addr().unwrap().port()));
            assert_eq!(old.read(&mut [0]).await.unwrap(), 0);
            assert_eq!(new.read(&mut [0]).await.unwrap(), 0);
            assert!(!new_route.connected());
        }).await.unwrap();
    }
}
