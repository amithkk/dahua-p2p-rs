//! Relay agent lifecycle management.

use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::UdpSocket;
use tracing::{debug, info};

use crate::config::*;
use crate::error::{Error, Result};
use crate::protocol::cmob::CmobClient;
use crate::protocol::wsse;
use crate::tunnel::discovery::InfrastructureInfo;

/// Allocated relay agent info
#[derive(Debug, Clone)]
pub struct RelayAgent {
    pub host: String,
    pub port: u16,
    pub token: String,
}

/// Allocate a relay agent
pub async fn allocate_agent(
    cmob: &CmobClient,
    infra: &InfrastructureInfo,
    serial: &str,
) -> Result<RelayAgent> {
    let addr: SocketAddr = format!("{}:{}", infra.relay_host, infra.relay_port)
        .parse()
        .map_err(|e| Error::Other(format!("Invalid relay address: {e}")))?;

    let body = format!("<body><Dev>{serial}</Dev></body>");
    let resp = cmob
        .request(addr, "POST", "/relay/agent", &body, "", Duration::from_secs(5), 5, None)
        .await?;

    if resp.status != 200 {
        return Err(Error::CmobFailed {
            status: resp.status,
            reason: resp.reason,
        });
    }

    let agent_addr = resp.fields.get("Agent").ok_or(Error::NoRelay)?;
    let token = resp.fields.get("Token").cloned().unwrap_or_default();

    let (host, port) = if let Some((h, p)) = agent_addr.rsplit_once(':') {
        (h.to_string(), p.parse().unwrap_or(0))
    } else {
        return Err(Error::Parse("Invalid agent address".into()));
    };

    info!("Agent: {host}:{port}");
    info!("Token: {token}");

    Ok(RelayAgent { host, port, token })
}

/// Start relay session on the provided socket.
///
/// CRITICAL: The same socket must be used for PTCP afterwards.
pub async fn start_session(
    cmob: &CmobClient,
    sock: &UdpSocket,
    agent: &RelayAgent,
    serial: &str,
) -> Result<(String, u32)> {
    let addr: SocketAddr = format!("{}:{}", agent.host, agent.port)
        .parse()
        .map_err(|e| Error::Other(format!("Invalid agent address: {e}")))?;

    let body = format!(
        "<body><SID>{}:{}</SID><Dev>{serial}</Dev></body>",
        agent.host, agent.port
    );
    let resp = cmob
        .request(
            addr,
            "POST",
            &format!("/relay/start/{}", agent.token),
            &body,
            "",
            Duration::from_secs(5),
            3,
            Some(sock),
        )
        .await?;

    if resp.status != 200 {
        return Err(Error::CmobFailed {
            status: resp.status,
            reason: resp.reason,
        });
    }

    let sid = resp.fields.get("SID").cloned().unwrap_or_default();
    let timeout_s: u32 = resp
        .fields
        .get("Time")
        .and_then(|t| t.parse().ok())
        .unwrap_or(30);

    info!("SID: {sid}, Timeout: {timeout_s}s");
    Ok((sid, timeout_s))
}

/// Send relay-channel notification to P2P server (fire-and-forget).
///
/// This tells the device to connect to our relay agent.
pub async fn send_relay_channel(
    p2p_ak: &str,
    p2p_sk: &str,
    _p2p_server: &str,
    p2p_port: u16,
    us_host: &str,
    serial: &str,
    agent: &RelayAgent,
    username: &str,
    password: &str,
) -> Result<()> {
    use base64::Engine;
    use md5::Digest;

    // DevAuth = base64(md5("admin:Login to huashi:admin@123"))
    let mut h = md5::Md5::new();
    h.update(format!("{username}:Login to huashi:{password}").as_bytes());
    let dev_auth = base64::engine::general_purpose::STANDARD.encode(h.finalize());

    let client_id = format!("{:032x}:25001", rand::random::<u128>());
    let nonce: u32 = rand::random();

    let body = format!(
        "<body>\
         <CreateDate>{}</CreateDate>\
         <DevAuth>{dev_auth}</DevAuth>\
         <Nonce>{nonce}</Nonce>\
         <UserName>{username}</UserName>\
         <sVersion>1.1.0</sVersion>\
         <ClientId>{client_id}</ClientId>\
         <agentAddr>{}:{}</agentAddr>\
         </body>",
        chrono::Utc::now().timestamp(),
        agent.host,
        agent.port,
    );

    let extra = "X-Version: 6.7.15\r\nX-Sversion: 1.1.0\r\nX-ToUType: Client/Dmss_Android\r\n";

    let (auth, xwsse) = wsse::wsse_headers(p2p_ak, p2p_sk, REALM_DHP2P);
    let cseq: u32 = rand::random::<u32>() % 100_000;

    let http = format!(
        "POST /device/{serial}/relay-channel HTTP/1.1\r\n\
         Host: cmob\r\nCMOB-Version: 3.0\r\nCSeq: {cseq}\r\n\
         Authorization: {auth}\r\nX-WSSE: {xwsse}\r\n{extra}\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    );

    let mut pkt = Vec::with_capacity(2 + http.len());
    pkt.extend_from_slice(CMOB_PREFIX);
    pkt.extend_from_slice(http.as_bytes());

    // Send to US host on P2P port (same datacenter)
    let target: SocketAddr = format!("{us_host}:{p2p_port}")
        .parse()
        .map_err(|e| Error::Other(format!("Invalid target: {e}")))?;

    let sock = UdpSocket::bind("0.0.0.0:0").await?;
    sock.send_to(&pkt, target).await?;
    info!("Sent relay-channel to {target}");

    Ok(())
}

/// Wait for "Server Nat Info" response on the relay socket (device connected).
pub async fn wait_for_device(sock: &UdpSocket, timeout: Duration) -> Result<()> {
    let mut buf = vec![0u8; 4096];
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        if tokio::time::Instant::now() >= deadline {
            return Err(Error::Timeout("waiting for device".into()));
        }
        let remaining = deadline - tokio::time::Instant::now();
        match tokio::time::timeout(remaining, sock.recv_from(&mut buf)).await {
            Ok(Ok((n, _addr))) => {
                let data = &buf[..n];
                // Relay agent sends raw HTTP (no NF prefix) after relay/start
                if data.starts_with(b"HTTP") {
                    let text = String::from_utf8_lossy(data);
                    if text.contains("Nat Info") {
                        info!("Device connected to relay!");
                        return Ok(());
                    }
                    debug!("Relay signal: {}", text.lines().next().unwrap_or(""));
                } else if data.starts_with(PTCP_MAGIC) {
                    // PTCP packet arrived — device already connected
                    return Ok(());
                }
            }
            Ok(Err(e)) => return Err(e.into()),
            Err(_) => return Err(Error::Timeout("waiting for device".into())),
        }
    }
}
