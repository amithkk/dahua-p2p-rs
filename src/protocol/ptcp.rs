//! PTCP (Phony TCP) — reliable UDP transport.
//!
//! Wire format (24 bytes, big-endian):
//!   [0:4]   "PTCP" magic
//!   [4:8]   sequence number
//!   [8:12]  ack number
//!   [12:14] flags (0x0002 = SYN)
//!   [14:16] window size
//!   [16:20] timestamp (ms)
//!   [20:24] timestamp echo

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut, BufMut};
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use tracing::{debug, trace};

use crate::config::*;
use crate::error::{Error, Result};

/// Build a PTCP packet
pub fn build_packet(
    seq: u32,
    ack: u32,
    flags: u16,
    window: u16,
    ts_echo: u32,
    payload: &[u8],
) -> Vec<u8> {
    let ts = now_ms();
    let mut pkt = Vec::with_capacity(PTCP_HEADER_SIZE + payload.len());
    pkt.extend_from_slice(PTCP_MAGIC);
    pkt.extend_from_slice(&seq.to_be_bytes());
    pkt.extend_from_slice(&ack.to_be_bytes());
    pkt.extend_from_slice(&flags.to_be_bytes());
    pkt.extend_from_slice(&window.to_be_bytes());
    pkt.extend_from_slice(&ts.to_be_bytes());
    pkt.extend_from_slice(&ts_echo.to_be_bytes());
    pkt.extend_from_slice(payload);
    pkt
}

/// Parse a PTCP packet header
#[derive(Debug, Clone)]
pub struct PtcpPacket {
    pub seq: u32,
    pub ack: u32,
    pub flags: u16,
    pub window: u16,
    pub timestamp: u32,
    pub ts_echo: u32,
    pub payload: Bytes,
}

impl PtcpPacket {
    pub fn parse(data: &[u8]) -> Option<Self> {
        if data.len() < PTCP_HEADER_SIZE || &data[..4] != PTCP_MAGIC {
            return None;
        }
        Some(Self {
            seq: u32::from_be_bytes(data[4..8].try_into().ok()?),
            ack: u32::from_be_bytes(data[8..12].try_into().ok()?),
            flags: u16::from_be_bytes(data[12..14].try_into().ok()?),
            window: u16::from_be_bytes(data[14..16].try_into().ok()?),
            timestamp: u32::from_be_bytes(data[16..20].try_into().ok()?),
            ts_echo: u32::from_be_bytes(data[20..24].try_into().ok()?),
            payload: Bytes::copy_from_slice(&data[PTCP_HEADER_SIZE..]),
        })
    }

    pub fn is_syn(&self) -> bool {
        self.flags & PTCP_FLAG_SYN != 0
    }
}

fn now_ms() -> u32 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u32
}

/// PTCP connection state
const STATE_CLOSED: u8 = 0;
const STATE_SYN_SENT: u8 = 1;
const STATE_ESTABLISHED: u8 = 2;

/// PTCP connection over a shared UDP socket.
///
/// The socket is shared (via Arc) because the same socket is used for
/// relay/start CMOB signaling and then PTCP data.
pub struct PtcpConnection {
    pub sock: Arc<UdpSocket>,
    pub remote: SocketAddr,
    local_seq: AtomicU32,
    remote_seq: AtomicU32,
    ts_echo: AtomicU32,
    state: AtomicU8,
    send_lock: Mutex<()>,
    /// Reorder buffer: maps seq → payload for out-of-order packets
    reorder_buf: Mutex<BTreeMap<u32, Bytes>>,
    /// Assembled in-order data ready to be returned
    ready_buf: Mutex<BytesMut>,
    /// When we first detected an unfilled gap (for time-based skip)
    gap_since: Mutex<Option<tokio::time::Instant>>,
}

impl PtcpConnection {
    pub fn new(sock: Arc<UdpSocket>, remote: SocketAddr) -> Self {
        Self {
            sock,
            remote,
            local_seq: AtomicU32::new(0),
            remote_seq: AtomicU32::new(0),
            ts_echo: AtomicU32::new(0),
            state: AtomicU8::new(STATE_CLOSED),
            send_lock: Mutex::new(()),
            reorder_buf: Mutex::new(BTreeMap::new()),
            ready_buf: Mutex::new(BytesMut::with_capacity(65536)),
            gap_since: Mutex::new(None),
        }
    }

    /// Perform PTCP 3-way handshake
    pub async fn connect(&self, timeout: Duration) -> Result<()> {
        let syn = build_packet(0, 0, PTCP_FLAG_SYN, 0xFFFF, 0, PTCP_SYN_OPTION);
        let deadline = tokio::time::Instant::now() + timeout;
        let mut retransmit = Duration::from_millis(500);
        let mut attempt = 0u32;

        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::PtcpHandshakeFailed);
            }
            attempt += 1;
            debug!("[PTCP] SYN #{attempt} → {}", self.remote);
            self.sock.send_to(&syn, self.remote).await?;
            self.state.store(STATE_SYN_SENT, Ordering::Release);

            let mut buf = vec![0u8; 65536];
            let wait = std::cmp::min(retransmit, deadline - tokio::time::Instant::now());
            match tokio::time::timeout(wait, self.sock.recv_from(&mut buf)).await {
                Ok(Ok((n, _addr))) => {
                    if let Some(pkt) = PtcpPacket::parse(&buf[..n]) {
                        if pkt.is_syn() {
                            // SYN-ACK received
                            self.local_seq.store(pkt.ack, Ordering::Release);
                            self.remote_seq.store(pkt.ack, Ordering::Release);
                            self.ts_echo.store(pkt.timestamp, Ordering::Release);

                            // Send ACK
                            let ack_pkt = build_packet(
                                pkt.ack,
                                pkt.ack,
                                0,
                                0xFFFF,
                                pkt.timestamp,
                                &[],
                            );
                            self.sock.send_to(&ack_pkt, self.remote).await?;
                            self.state.store(STATE_ESTABLISHED, Ordering::Release);
                            debug!(
                                "[PTCP] ESTABLISHED (local_seq={}, remote_seq={})",
                                pkt.ack, pkt.ack
                            );
                            return Ok(());
                        }
                    }
                }
                Ok(Err(e)) => return Err(e.into()),
                Err(_) => {
                    retransmit = std::cmp::min(retransmit * 2, Duration::from_secs(3));
                }
            }
        }
    }

    /// Send data over PTCP (fragments at MSS boundary)
    pub async fn send(&self, data: &[u8]) -> Result<usize> {
        if self.state.load(Ordering::Acquire) != STATE_ESTABLISHED {
            return Err(Error::Protocol("PTCP not established".into()));
        }
        let _lock = self.send_lock.lock().await;
        let mut sent = 0;
        for chunk in data.chunks(PTCP_MSS) {
            let seq = self.local_seq.load(Ordering::Acquire);
            let ack = self.remote_seq.load(Ordering::Acquire);
            let tse = self.ts_echo.load(Ordering::Acquire);
            let pkt = build_packet(seq, ack, 0, 0xFFFF, tse, chunk);
            trace!("[PTCP TX] seq={seq} ack={ack} len={}", chunk.len());
            self.sock.send_to(&pkt, self.remote).await?;
            self.local_seq.fetch_add(chunk.len() as u32, Ordering::AcqRel);
            sent += chunk.len();
        }
        Ok(sent)
    }

    /// Receive a PTCP packet with reorder buffer.
    /// Returns in-order reassembled data (may be empty if waiting for missing packets).
    pub async fn recv(&self, timeout: Duration) -> Result<Bytes> {
        if self.state.load(Ordering::Acquire) != STATE_ESTABLISHED {
            return Err(Error::Protocol("PTCP not established".into()));
        }

        // First check if ready_buf has data from previous reorder flushes
        {
            let mut ready = self.ready_buf.lock().await;
            if !ready.is_empty() {
                let data = ready.split().freeze();
                return Ok(data);
            }
        }

        let mut buf = vec![0u8; 65536];
        let (n, _) = tokio::time::timeout(timeout, self.sock.recv_from(&mut buf))
            .await
            .map_err(|_| Error::Timeout("PTCP recv".into()))??;

        let pkt = match PtcpPacket::parse(&buf[..n]) {
            Some(p) => {
                if !p.payload.is_empty() {
                    trace!("[PTCP RX] seq={} ack={} len={} flags={:#06x}", p.seq, p.ack, p.payload.len(), p.flags);
                }
                p
            }
            None => {
                trace!("[PTCP RX] Non-PTCP ({n}B): {:02x?}", &buf[..n.min(20)]);
                return Ok(Bytes::new());
            }
        };

        self.ts_echo.store(pkt.timestamp, Ordering::Release);

        // Filter relay control packets (flags=0x0100) — not sub-channel data
        if pkt.flags & 0x0100 != 0 {
            return Ok(Bytes::new());
        }

        if pkt.payload.is_empty() {
            return Ok(Bytes::new());
        }

        let expected = self.remote_seq.load(Ordering::Acquire);
        let pkt_end = pkt.seq + pkt.payload.len() as u32;

        if pkt_end <= expected {
            // Fully duplicate — already received this data
            trace!("[PTCP] dup seq={} end={} (expected={})", pkt.seq, pkt_end, expected);
            self.send_ack().await?;
            return Ok(Bytes::new());
        }

        if pkt.seq == expected {
            // In-order: this is the next expected packet
            let mut ready = self.ready_buf.lock().await;
            ready.put_slice(&pkt.payload);
            self.remote_seq.store(pkt_end, Ordering::Release);

            // Gap filled — clear the gap timer and flush contiguous buffered packets
            *self.gap_since.lock().await = None;
            let mut reorder = self.reorder_buf.lock().await;
            loop {
                let next_expected = self.remote_seq.load(Ordering::Acquire);
                if let Some(data) = reorder.remove(&next_expected) {
                    let end = next_expected + data.len() as u32;
                    ready.put_slice(&data);
                    self.remote_seq.store(end, Ordering::Release);
                } else {
                    break;
                }
            }
            drop(reorder);

            self.send_ack().await?;
            let data = ready.split().freeze();
            return Ok(data);
        }

        // Out-of-order (gap): buffer and wait for retransmission
        let mut ready = self.ready_buf.lock().await;
        {
            let mut reorder = self.reorder_buf.lock().await;
            reorder.insert(pkt.seq, pkt.payload);

            // Start gap timer on first out-of-order packet
            let mut gap_since = self.gap_since.lock().await;
            if gap_since.is_none() {
                *gap_since = Some(tokio::time::Instant::now());
            }

            // Only skip gap after 500ms timeout OR 256 buffered packets (safety limit)
            let should_skip = reorder.len() > 256
                || gap_since.map_or(false, |t| t.elapsed() > Duration::from_millis(500));

            if should_skip {
                if let Some((&first_seq, _)) = reorder.iter().next() {
                    let gap = first_seq.wrapping_sub(expected);
                    tracing::warn!("[PTCP] gap timeout: skipping {gap}B (waited {:?})",
                        gap_since.map(|t| t.elapsed()));
                    self.remote_seq.store(first_seq, Ordering::Release);

                    // Flush contiguous buffered packets
                    loop {
                        let next = self.remote_seq.load(Ordering::Acquire);
                        if let Some(data) = reorder.remove(&next) {
                            let end = next + data.len() as u32;
                            ready.put_slice(&data);
                            self.remote_seq.store(end, Ordering::Release);
                        } else {
                            break;
                        }
                    }
                }
                *gap_since = None;
            }
        }

        // Send duplicate ACK to trigger sender retransmission
        self.send_ack().await?;

        if !ready.is_empty() {
            let data = ready.split().freeze();
            return Ok(data);
        }
        Ok(Bytes::new())
    }

    /// Send a pure ACK (flags=0, no payload) — normal data acknowledgment.
    pub async fn send_ack(&self) -> Result<()> {
        let seq = self.local_seq.load(Ordering::Acquire);
        let ack = self.remote_seq.load(Ordering::Acquire);
        let tse = self.ts_echo.load(Ordering::Acquire);
        let pkt = build_packet(seq, ack, 0, 0xFFFF, tse, &[]);
        self.sock.send_to(&pkt, self.remote).await?;

        // Also send relay keepalive (flags=0x0100 + 11-byte payload).
        // The relay needs these to keep the session alive.
        let mut payload = [0x0a, 0x00, 0x08, 0, 0, 0, 0, 0x00, 0x00, 0x0b, 0x05];
        payload[3..7].copy_from_slice(&ack.to_le_bytes());
        let ka = build_packet(seq, ack, 0x0100, 0xFFFF, tse, &payload);
        self.sock.send_to(&ka, self.remote).await?;
        Ok(())
    }

    pub fn is_established(&self) -> bool {
        self.state.load(Ordering::Acquire) == STATE_ESTABLISHED
    }
}
