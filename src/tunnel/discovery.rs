//! P2P infrastructure discovery.

use std::net::SocketAddr;
use tokio::net::lookup_host;
use tracing::info;

use crate::config::*;
use crate::error::{Error, Result};
use crate::protocol::cmob::CmobClient;

/// Resolve a host:port string to a SocketAddr (handles DNS)
pub async fn resolve(host: &str, port: u16) -> Result<SocketAddr> {
    let addr_str = format!("{host}:{port}");
    let mut addrs = lookup_host(&addr_str)
        .await
        .map_err(|e| Error::Other(format!("DNS resolve failed for {addr_str}: {e}")))?;
    addrs
        .next()
        .ok_or_else(|| Error::Other(format!("No addresses for {addr_str}")))
}

/// Discovered P2P infrastructure
#[derive(Debug, Clone)]
pub struct InfrastructureInfo {
    pub ds_host: String,
    pub ds_port: u16,
    pub us_host: String,
    pub us_port: u16,
    pub relay_host: String,
    pub relay_port: u16,
}

/// Discover P2P infrastructure for a device serial.
pub async fn discover(
    p2p_cmob: &CmobClient,
    relay_cmob: &CmobClient,
    server: &str,
    port: u16,
    serial: &str,
) -> Result<InfrastructureInfo> {
    let server_addr = resolve(server, port).await?;

    // Query p2psrv for device/user service
    info!("Discovering infrastructure for {serial}...");
    let resp = p2p_cmob
        .request(
            server_addr,
            "GET",
            &format!("/online/p2psrv/{serial}"),
            "",
            "",
            std::time::Duration::from_secs(5),
            3,
            None,
        )
        .await?;

    if resp.status != 200 {
        return Err(Error::CmobFailed {
            status: resp.status,
            reason: resp.reason,
        });
    }

    let ds = resp.fields.get("DS").cloned().unwrap_or_default();
    let us = resp.fields.get("US").cloned().unwrap_or_default();

    let (ds_host, ds_port) = parse_host_port(&ds, 8802);
    let (us_host, us_port) = parse_host_port(&us, DEFAULT_US_PORT);

    info!("Device Server: {ds_host}:{ds_port}");
    info!("User Service: {us_host}:{us_port}");

    // Query relay server
    let relay_resp = relay_cmob
        .request(
            server_addr,
            "GET",
            "/online/relay",
            "",
            "",
            std::time::Duration::from_secs(5),
            3,
            None,
        )
        .await?;

    let relay_addr = relay_resp.fields.get("Address").cloned().unwrap_or_default();
    let (relay_host, relay_port) = parse_host_port(&relay_addr, DEFAULT_RELAY_PORT);
    info!("Relay Server: {relay_host}:{relay_port}");

    Ok(InfrastructureInfo {
        ds_host,
        ds_port,
        us_host,
        us_port,
        relay_host,
        relay_port,
    })
}

/// Probe device online status
pub async fn probe_device(
    cmob: &CmobClient,
    us_host: &str,
    us_port: u16,
    serial: &str,
) -> Result<bool> {
    let addr: SocketAddr = format!("{us_host}:{us_port}")
        .parse()
        .map_err(|e| Error::Other(format!("Invalid US address: {e}")))?;

    let resp = cmob
        .request(
            addr,
            "GET",
            &format!("/probe/device/{serial}"),
            "",
            "",
            std::time::Duration::from_secs(5),
            3,
            None,
        )
        .await?;

    Ok(resp.status == 200)
}

fn parse_host_port(s: &str, default_port: u16) -> (String, u16) {
    if let Some((host, port_str)) = s.rsplit_once(':') {
        let port = port_str.parse().unwrap_or(default_port);
        (host.to_string(), port)
    } else {
        (s.to_string(), default_port)
    }
}
