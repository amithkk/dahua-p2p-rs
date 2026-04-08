//! Session orchestration: discover → relay → PTCP → login → stream.
//!
//! Split into two phases:
//!   1. `establish_tunnel()` — one per device (discovery + relay + PTCP + login)
//!   2. `Tunnel::add_channel()` — one per camera channel (AddObject + video sub-channel + Monitor)

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, Mutex};
use tracing::{info, warn};

use crate::config::*;
use crate::error::{Error, Result};
use crate::protocol::{cmob::CmobClient, commands, dhbin, ptcp::PtcpConnection, subchannel::SubChannelMux};
use crate::tunnel::{discovery, relay};

/// Stream type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamType {
    Main = 0,
    Sub = 1,
}

/// A shared P2P tunnel to a device (one relay session, one PTCP connection).
pub struct Tunnel {
    pub mux: Arc<SubChannelMux>,
    pub ptcp: Arc<PtcpConnection>,
    rpc_session: u32,
    ctrl_session: u32,
    /// Control channel receiver — protected by mutex since add_channel is called sequentially
    ctrl_rx: Mutex<mpsc::Receiver<Bytes>>,
    /// Track video session IDs for keepalives
    video_sessions: Mutex<Vec<u32>>,
}

/// A single camera channel on a shared tunnel.
pub struct CameraSession {
    pub video_rx: mpsc::Receiver<Bytes>,
}

/// Establish a shared tunnel to the device (steps 1-9).
///
/// Call once per device. Then use `tunnel.add_channel()` for each camera.
pub async fn establish_tunnel(
    serial: &str,
    username: &str,
    password: &str,
    p2p_server: &str,
    p2p_port: u16,
) -> Result<Tunnel> {
    let p2p_cmob = CmobClient::new(&P2P_AK, &P2P_SK);
    let relay_cmob = CmobClient::new(&RELAY_AK, &RELAY_SK);

    // Step 1: Discover
    let infra = discovery::discover(&p2p_cmob, &relay_cmob, p2p_server, p2p_port, serial).await?;

    // Step 2: Probe device
    let online = discovery::probe_device(&p2p_cmob, &infra.us_host, infra.us_port, serial).await?;
    if !online {
        warn!("Device probe returned offline");
    }

    // Step 3: Allocate relay agent
    let agent = relay::allocate_agent(&relay_cmob, &infra, serial).await?;

    // Step 4: Create UDP socket + start relay session
    let sock2 = socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::DGRAM, None)?;
    sock2.bind(&"0.0.0.0:0".parse::<SocketAddr>().unwrap().into())?;
    sock2.set_recv_buffer_size(2 * 1024 * 1024)?;
    sock2.set_nonblocking(true)?;
    let sock = UdpSocket::from_std(sock2.into())?;
    info!("Local UDP port: {}", sock.local_addr()?.port());

    let (_sid, timeout_s) = relay::start_session(&relay_cmob, &sock, &agent, serial).await?;

    // Step 5: Send relay-channel notification
    relay::send_relay_channel(
        &P2P_AK, &P2P_SK, p2p_server, p2p_port,
        &infra.us_host, serial, &agent, username, password,
    ).await?;

    // Step 6: Wait for device
    relay::wait_for_device(&sock, Duration::from_secs(30)).await?;

    // Step 7: PTCP handshake
    let agent_addr: SocketAddr = format!("{}:{}", agent.host, agent.port)
        .parse()
        .map_err(|e| Error::Other(format!("Invalid agent addr: {e}")))?;
    let sock = Arc::new(sock);
    let ptcp = Arc::new(PtcpConnection::new(sock, agent_addr));
    ptcp.connect(Duration::from_secs(timeout_s as u64)).await?;

    // Step 8: Open control sub-channel
    let mux = Arc::new(SubChannelMux::new(ptcp.clone()));
    let (ctrl_session, mut ctrl_rx) = mux.open_channel(P2P_CLIENT_PORT).await?;
    mux.wait_conn_direct(ctrl_session, Duration::from_secs(10)).await?;
    info!("Control channel opened: {ctrl_session:#010x}");

    // Start dispatcher
    let mux_disp = mux.clone();
    tokio::spawn(async move { mux_disp.run_dispatcher().await; });
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Step 9: DH-bin login
    let login_init = dhbin::build_request(&[], 1);
    mux.send_on(ctrl_session, &login_init).await?;

    let challenge_data = ctrl_rx.recv().await.ok_or(Error::LoginFailed("no challenge".into()))?;
    if challenge_data.len() < DHBIN_HEADER_SIZE {
        return Err(Error::LoginFailed(format!("challenge too short ({}B)", challenge_data.len())));
    }
    let challenge_text = String::from_utf8_lossy(&challenge_data[DHBIN_HEADER_SIZE..]);
    let (realm, random) = dhbin::parse_challenge(&challenge_text)
        .ok_or(Error::LoginFailed("invalid challenge".into()))?;
    info!("Challenge: Realm={realm}");

    let _resp_hdr = dhbin::DhBinResponse::parse(&challenge_data)
        .ok_or(Error::LoginFailed("invalid response header".into()))?;

    let login_hash = dhbin::compute_login_hash(username, password, &realm, &random);
    let login_body = format!("{username}&&{login_hash}");
    let login_pkt = dhbin::build_request(login_body.as_bytes(), 2);
    mux.send_on(ctrl_session, &login_pkt).await?;

    let login_resp_data = ctrl_rx.recv().await.ok_or(Error::LoginFailed("no response".into()))?;
    let login_resp = dhbin::DhBinResponse::parse(&login_resp_data)
        .ok_or(Error::LoginFailed("invalid login response".into()))?;
    if login_resp.magic != DHBIN_RESPONSE_MAGIC {
        return Err(Error::LoginFailed("unexpected magic".into()));
    }
    let rpc_session = login_resp.rpc_session;
    info!("Login OK! Session={rpc_session} ({rpc_session:#010x})");

    // Start keepalive task (tunnel-level)
    let mux_ka = mux.clone();
    let ka_ctrl = ctrl_session;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let _ = mux_ka.send_keepalive().await;
            let dhbin_ka = [0xa1u8; 1].iter().chain(&[0u8; 31]).copied().collect::<Vec<_>>();
            let _ = mux_ka.send_on(ka_ctrl, &dhbin_ka).await;
        }
    });

    // Send initial keepalive
    let ka = [SUBCHAN_KEEPALIVE, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    let _ = ptcp.send(&ka).await;

    Ok(Tunnel {
        mux,
        ptcp,
        rpc_session,
        ctrl_session,
        ctrl_rx: Mutex::new(ctrl_rx),
        video_sessions: Mutex::new(Vec::new()),
    })
}

impl Tunnel {
    /// Read next command response (0xf4) from ctrl_rx, skipping keepalive/other messages.
    async fn recv_command(ctrl_rx: &mut mpsc::Receiver<Bytes>, timeout: Duration) -> Option<Bytes> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() { return None; }
            match tokio::time::timeout(remaining, ctrl_rx.recv()).await {
                Ok(Some(data)) => {
                    if data.len() >= DHBIN_HEADER_SIZE {
                        let magic = data[0];
                        // 0xf4 = command response, 0xb0 = DH-bin response (login etc.)
                        if magic == CMD_MAGIC || magic == DHBIN_RESPONSE_MAGIC {
                            return Some(data);
                        }
                        // Skip keepalive responses (0xa1, 0xb0 with body_len=0, etc.)
                        continue;
                    }
                    // Short message — skip
                    continue;
                }
                Ok(None) => return None, // channel closed
                Err(_) => return None,    // timeout
            }
        }
    }

    /// Add a camera channel to this tunnel (steps 10-13).
    pub async fn add_channel(&self, channel: u32, stream_type: StreamType) -> Result<CameraSession> {
        let mut ctrl_rx = self.ctrl_rx.lock().await;

        // Step 10: AddObject
        let add_obj_cmd = commands::build_command(&commands::add_object(1));
        self.mux.send_on(self.ctrl_session, &add_obj_cmd).await?;

        let add_resp = Self::recv_command(&mut ctrl_rx, Duration::from_secs(5)).await
            .ok_or(Error::Protocol("no AddObject response".into()))?;
        let add_text = commands::parse_response(&add_resp).unwrap_or_default();
        let conn_id = commands::parse_connection_id(&add_text)
            .ok_or(Error::Protocol(format!("No ConnectionID in: {add_text}")))?;
        info!("Ch{channel}: ConnectionID: {conn_id}");

        // Step 11: Open video sub-channel
        let (video_session, mut video_rx) = self.mux.open_channel(P2P_CLIENT_PORT).await?;
        self.mux.wait_conn(video_session, &mut video_rx, Duration::from_secs(10)).await?;
        info!("Ch{channel}: Video channel opened: {video_session:#010x}");

        // Step 12: AckSubChannel (on VIDEO channel)
        let ack_text = commands::ack_sub_channel(self.rpc_session, conn_id);
        let ack_cmd = commands::build_command(&ack_text);
        self.mux.send_on(video_session, &ack_cmd).await?;

        // Consume AckSubChannel response
        match tokio::time::timeout(Duration::from_secs(5), video_rx.recv()).await {
            Ok(Some(data)) => {
                let preview = String::from_utf8_lossy(&data[..data.len().min(60)]);
                info!("Ch{channel}: AckSubChannel response: {preview}");
            }
            _ => warn!("Ch{channel}: No AckSubChannel response (continuing)"),
        }

        // Step 13: Monitor.General (on CONTROL channel)
        let monitor_cmd = commands::build_command(
            &commands::start_monitor(2, channel - 1, conn_id, stream_type as u32)
        );
        self.mux.send_on(self.ctrl_session, &monitor_cmd).await?;
        info!("Ch{channel}: Started monitor: stream={}", stream_type as u32);

        // Consume Monitor response
        match Self::recv_command(&mut ctrl_rx, Duration::from_secs(5)).await {
            Some(data) => {
                let preview = String::from_utf8_lossy(&data[..data.len().min(60)]);
                info!("Ch{channel}: Monitor response: {preview}");
            }
            None => warn!("Ch{channel}: No Monitor response (continuing)"),
        }

        // Drain any extra control messages
        loop {
            match tokio::time::timeout(Duration::from_millis(200), ctrl_rx.recv()).await {
                Ok(Some(_)) => continue,
                _ => break,
            }
        }

        // Track video session for keepalives
        self.video_sessions.lock().await.push(video_session);

        // Start per-channel DH-bin keepalive on video sub-channel
        let mux_ka = self.mux.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let dhbin_ka = [0xa1u8; 1].iter().chain(&[0u8; 31]).copied().collect::<Vec<_>>();
                if mux_ka.send_on(video_session, &dhbin_ka).await.is_err() {
                    break; // tunnel died
                }
            }
        });

        Ok(CameraSession { video_rx })
    }
}

// Keep the old convenience function for backward compatibility
pub async fn establish(
    serial: &str,
    username: &str,
    password: &str,
    channel: u32,
    stream_type: StreamType,
    p2p_server: &str,
    p2p_port: u16,
) -> Result<CameraSession> {
    let tunnel = establish_tunnel(serial, username, password, p2p_server, p2p_port).await?;
    tunnel.add_channel(channel, stream_type).await
}
