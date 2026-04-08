//! Sub-channel multiplexer over PTCP.
//!
//! Header (12 bytes, big-endian):
//!   [0]     type: 0x11=init, 0x12=ack, 0x10=data, 0x13=keepalive
//!   [1:4]   length (24-bit)
//!   [4:8]   session_id
//!   [8:12]  flags (usually 0)

use std::collections::HashMap;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use rand::Rng;
use tokio::sync::{mpsc, Mutex};
use tracing::{debug, trace, warn};

use crate::config::*;
use crate::error::{Error, Result};
use crate::protocol::ptcp::PtcpConnection;

/// Build a sub-channel header (12 bytes)
pub fn build_header(msg_type: u8, session_id: u32, payload_len: usize) -> Vec<u8> {
    let mut hdr = Vec::with_capacity(SUBCHAN_HEADER_SIZE);
    hdr.push(msg_type);
    // 24-bit length (big-endian)
    hdr.push(((payload_len >> 16) & 0xFF) as u8);
    hdr.push(((payload_len >> 8) & 0xFF) as u8);
    hdr.push((payload_len & 0xFF) as u8);
    hdr.extend_from_slice(&session_id.to_be_bytes());
    hdr.extend_from_slice(&0u32.to_be_bytes()); // flags
    hdr
}

/// Parse sub-channel header
#[derive(Debug, Clone)]
pub struct SubChannelPacket {
    pub msg_type: u8,
    pub length: u32,
    pub session_id: u32,
    pub flags: u32,
    pub payload: Bytes,
}

impl SubChannelPacket {
    pub fn parse(data: &[u8]) -> Option<Self> {
        if data.len() < SUBCHAN_HEADER_SIZE {
            return None;
        }
        let length = ((data[1] as u32) << 16) | ((data[2] as u32) << 8) | (data[3] as u32);
        Some(Self {
            msg_type: data[0],
            length,
            session_id: u32::from_be_bytes(data[4..8].try_into().ok()?),
            flags: u32::from_be_bytes(data[8..12].try_into().ok()?),
            payload: Bytes::copy_from_slice(&data[SUBCHAN_HEADER_SIZE..]),
        })
    }
}

/// Sub-channel multiplexer
pub struct SubChannelMux {
    ptcp: Arc<PtcpConnection>,
    channels: Arc<Mutex<HashMap<u32, mpsc::Sender<Bytes>>>>,
}

impl SubChannelMux {
    pub fn new(ptcp: Arc<PtcpConnection>) -> Self {
        Self {
            ptcp,
            channels: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Open a new sub-channel. Returns (session_id, data_receiver).
    pub async fn open_channel(&self, dest_port: u16) -> Result<(u32, mpsc::Receiver<Bytes>)> {
        let session_id: u32 = rand::thread_rng().gen_range(0x80000000..=0xFFFFFFFF);

        // Build init packet: header + addr (family=0, port, pad=0, ip=127.0.0.1)
        let mut init_payload = Vec::with_capacity(8);
        init_payload.extend_from_slice(&0u16.to_be_bytes()); // family
        init_payload.extend_from_slice(&dest_port.to_be_bytes());
        init_payload.extend_from_slice(&0x7f000001u32.to_be_bytes()); // 127.0.0.1

        let mut pkt = build_header(SUBCHAN_INIT, session_id, init_payload.len());
        pkt.extend_from_slice(&init_payload);
        self.ptcp.send(&pkt).await?;

        debug!("[CH] Sent init session={session_id:#010x} port={dest_port}");

        // Register channel
        let (tx, rx) = mpsc::channel(256);
        self.channels.lock().await.insert(session_id, tx);

        Ok((session_id, rx))
    }

    /// Send data on a specific sub-channel
    pub async fn send_on(&self, session_id: u32, data: &[u8]) -> Result<()> {
        let mut pkt = build_header(SUBCHAN_DATA, session_id, data.len());
        pkt.extend_from_slice(data);
        self.ptcp.send(&pkt).await?;
        Ok(())
    }

    /// Send a keepalive (0x13 + 11 zero bytes)
    pub async fn send_keepalive(&self) -> Result<()> {
        let pkt = vec![SUBCHAN_KEEPALIVE; 1]
            .into_iter()
            .chain(std::iter::repeat(0u8).take(11))
            .collect::<Vec<_>>();
        self.ptcp.send(&pkt).await?;
        Ok(())
    }

    /// Wait for CONN by reading PTCP directly (use BEFORE dispatcher starts).
    pub async fn wait_conn_direct(
        &self,
        session_id: u32,
        timeout: std::time::Duration,
    ) -> Result<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(crate::error::Error::Timeout("waiting for CONN".into()));
            }
            match self.ptcp.recv(std::time::Duration::from_secs(2)).await {
                Ok(data) => {
                    if let Some(pkt) = SubChannelPacket::parse(&data) {
                        if pkt.msg_type == SUBCHAN_ACK
                            && pkt.session_id == session_id
                            && pkt.payload.starts_with(b"CONN")
                        {
                            debug!("[CH] CONN for session {session_id:#010x}");
                            return Ok(());
                        }
                        // Route other packets through handle_packet
                        self.handle_packet(pkt).await;
                    }
                }
                Err(crate::error::Error::Timeout(_)) => continue,
                Err(e) => return Err(e),
            }
        }
    }

    /// Run the dispatcher loop — reads PTCP packets and routes to channels.
    /// This should be spawned as a tokio task.
    /// Run the dispatcher loop.
    ///
    /// PTCP fragments sub-channel packets across MSS boundaries.
    /// We reassemble by accumulating bytes in a buffer and parsing
    /// complete sub-channel packets from the front.
    pub async fn run_dispatcher(self: Arc<Self>) {
        debug!("[MUX] Dispatcher started");
        let mut buf = BytesMut::with_capacity(65536);
        let mut pkt_count = 0u64;
        let mut last_data = tokio::time::Instant::now();
        let mut _timeout_count = 0u64;

        loop {
            match self.ptcp.recv(std::time::Duration::from_secs(2)).await {
                Ok(data) => {
                    if data.is_empty() {
                        continue;
                    }
                    last_data = tokio::time::Instant::now();
                    _timeout_count = 0;
                    buf.extend_from_slice(&data);

                    // Process complete sub-channel packets from buffer
                    loop {
                        if buf.len() < SUBCHAN_HEADER_SIZE {
                            break;
                        }

                        let msg_type = buf[0];

                        // Keepalive: fixed 12 bytes
                        if msg_type == SUBCHAN_KEEPALIVE {
                            if buf.len() >= 12 {
                                let pkt_data = buf.split_to(12).freeze();
                                if let Some(pkt) = SubChannelPacket::parse(&pkt_data) {
                                    self.handle_packet(pkt).await;
                                }
                            }
                            break;
                        }

                        // Parse length from header
                        let payload_len = ((buf[1] as usize) << 16)
                            | ((buf[2] as usize) << 8)
                            | (buf[3] as usize);
                        let total_len = SUBCHAN_HEADER_SIZE + payload_len;

                        // For ACK (0x12), payload might include "CONN"/"DISC" text
                        // which isn't counted in the length field
                        let actual_total = if msg_type == SUBCHAN_ACK {
                            // ACK has: header(12) + text(4 typically)
                            SUBCHAN_HEADER_SIZE + 4.max(payload_len)
                        } else {
                            total_len
                        };

                        if buf.len() < actual_total {
                            break; // wait for more data
                        }

                        let pkt_data = buf.split_to(actual_total).freeze();
                        pkt_count += 1;

                        if let Some(pkt) = SubChannelPacket::parse(&pkt_data) {
                            if pkt_count <= 5 || pkt_count % 500 == 0 {
                                debug!(
                                    "[MUX] pkt#{pkt_count} type=0x{:02x} session={:#010x} len={}",
                                    pkt.msg_type, pkt.session_id, pkt.payload.len()
                                );
                            }
                            self.handle_packet(pkt).await;
                        }
                    }
                }
                Err(crate::error::Error::Timeout(_)) => {
                    _timeout_count += 1;
                    let idle = last_data.elapsed().as_secs();
                    if idle >= 6 {
                        warn!("[MUX] no data for {idle}s — stopping dispatcher ({pkt_count} pkts total)");
                        break;
                    }
                    continue;
                }
                Err(crate::error::Error::Protocol(ref msg)) => {
                    warn!("[MUX] Protocol error: {msg}");
                    continue;
                }
                Err(e) => {
                    warn!("[MUX] Dispatcher FATAL error: {e} — stopping");
                    break;
                }
            }
        }

        // Close all channel senders so receivers (video_rx) return None
        warn!("[MUX] Dispatcher exiting — closing {} channels", self.channels.lock().await.len());
        self.channels.lock().await.clear();
        // Also drop the PTCP connection to unblock any pending recv
        drop(buf);
    }

    async fn handle_packet(&self, pkt: SubChannelPacket) {
        match pkt.msg_type {
            SUBCHAN_INIT => {
                // Incoming channel init from device — respond with CONN
                debug!("[MUX] Incoming init session={:#010x}", pkt.session_id);
                let mut ack = build_header(SUBCHAN_ACK, pkt.session_id, 0);
                ack.extend_from_slice(b"CONN");
                let _ = self.ptcp.send(&ack).await;

                // Register channel for data
                let (tx, _rx) = mpsc::channel(256);
                self.channels.lock().await.insert(pkt.session_id, tx);
                // Note: _rx is dropped — caller would need to retrieve it
            }
            SUBCHAN_ACK => {
                let text = if pkt.payload.len() >= 4 {
                    String::from_utf8_lossy(&pkt.payload[..4]).to_string()
                } else {
                    String::new()
                };
                debug!("[MUX] Ack session={:#010x} text={text}", pkt.session_id);
                // Send ACK payload to the channel so wait_conn can receive it
                let channels = self.channels.lock().await;
                if let Some(tx) = channels.get(&pkt.session_id) {
                    let _ = tx.try_send(pkt.payload);
                }
            }
            SUBCHAN_DATA => {
                let channels = self.channels.lock().await;
                if let Some(tx) = channels.get(&pkt.session_id) {
                    if let Err(_e) = tx.try_send(pkt.payload) {
                        trace!("[MUX] Channel {:#010x} send failed", pkt.session_id);
                    }
                } else {
                    trace!("[MUX] Data for unknown session {:#010x}", pkt.session_id);
                }
            }
            SUBCHAN_KEEPALIVE => {
                // Respond with keepalive
                let _ = self.send_keepalive().await;
            }
            other => {
                trace!("[MUX] Unknown type {other:#04x}");
            }
        }
    }

    /// Wait for a CONN ack on a specific session.
    /// Reads from the channel's mpsc receiver (populated by the dispatcher).
    pub async fn wait_conn(
        &self,
        session_id: u32,
        rx: &mut mpsc::Receiver<Bytes>,
        timeout: std::time::Duration,
    ) -> Result<()> {
        match tokio::time::timeout(timeout, rx.recv()).await {
            Ok(Some(data)) => {
                // The dispatcher sends ACK payloads ("CONN" or "DISC") as raw bytes
                if data.starts_with(b"CONN") {
                    debug!("[CH] CONN for session {session_id:#010x}");
                    Ok(())
                } else {
                    Err(Error::SubChannelRejected { session: session_id })
                }
            }
            Ok(None) => Err(Error::SubChannelRejected { session: session_id }),
            Err(_) => Err(Error::Timeout("waiting for CONN".into())),
        }
    }
}
