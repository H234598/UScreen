use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

pub const DEFAULT_ADDRESS: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 5037));

pub fn explicitly_configured() -> bool {
    [
        "ADB_SERVER_SOCKET",
        "ANDROID_ADB_SERVER_ADDRESS",
        "ANDROID_ADB_SERVER_PORT",
    ]
    .into_iter()
    .any(|name| std::env::var_os(name).is_some())
}
