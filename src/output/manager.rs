//! Channel manager — on-demand P2P tunnel with shared relay session.
//!
//! One tunnel per device, multiple camera channels as sub-channels.
//! Each channel supports main (HD) and sub (SD) streams independently.
//! Output-agnostic: accepts a frame sink factory for HLS, RTSP, or any output.

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Instant;

use tracing::{info, warn};

use crate::{CameraStream, DahuaP2P, StreamType, Tunnel};

/// Identifies a specific stream: channel number + main/sub.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamId {
    pub channel: u32,
    pub stream_type: StreamType,
}

impl StreamId {
    pub fn main(channel: u32) -> Self { Self { channel, stream_type: StreamType::Main } }
    pub fn sub(channel: u32) -> Self { Self { channel, stream_type: StreamType::Sub } }

    /// Short label for logging/URLs: "1" for main, "1s" for sub
    pub fn label(&self) -> String {
        match self.stream_type {
            StreamType::Main => format!("{}", self.channel),
            StreamType::Sub => format!("{}s", self.channel),
        }
    }

    /// Parse from label: "1" → (1, Main), "1s" → (1, Sub)
    pub fn from_label(s: &str) -> Option<Self> {
        if let Some(ch) = s.strip_suffix('s') {
            ch.parse().ok().map(Self::sub)
        } else {
            s.parse().ok().map(Self::main)
        }
    }
}

/// Connection config.
#[derive(Clone)]
pub struct ChannelConfig {
    pub serial: String,
    pub username: String,
    pub password: String,
    pub server: String,
    pub port: u16,
}

/// Factory that creates a frame sink for a given stream.
/// Returns a SyncSender that receives H.264 Annex B byte-stream chunks.
pub type FrameSinkFactory = Arc<dyn Fn(StreamId) -> std::sync::mpsc::SyncSender<Vec<u8>> + Send + Sync>;

struct ActiveStream {
    #[allow(dead_code)]
    gst_tx: std::sync::mpsc::SyncSender<Vec<u8>>,
    last_consumer: Instant,
    stop_tx: tokio::sync::watch::Sender<bool>,
}

struct Inner {
    streams: HashMap<StreamId, Option<ActiveStream>>,
    tunnel: Option<Arc<Tunnel>>,
    tunnel_task_running: bool,
}

/// Manages a shared P2P tunnel with on-demand camera streams.
#[derive(Clone)]
pub struct ChannelManager {
    inner: Arc<StdMutex<Inner>>,
    config: ChannelConfig,
    available: Arc<Vec<StreamId>>,
    sink_factory: FrameSinkFactory,
}

impl ChannelManager {
    pub fn new(config: ChannelConfig, available: &[StreamId], sink_factory: FrameSinkFactory) -> Self {
        let mut streams = HashMap::new();
        for &sid in available {
            streams.insert(sid, None);
        }
        Self {
            inner: Arc::new(StdMutex::new(Inner {
                streams,
                tunnel: None,
                tunnel_task_running: false,
            })),
            config,
            available: Arc::new(available.to_vec()),
            sink_factory,
        }
    }

    pub fn available_streams(&self) -> &[StreamId] {
        &self.available
    }

    /// Ensure a stream is active. Starts tunnel if needed.
    pub fn ensure_active(&self, sid: StreamId) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(slot) = inner.streams.get_mut(&sid) {
            if let Some(active) = slot.as_mut() {
                active.last_consumer = Instant::now();
                return;
            }
        } else {
            // Stream not in available list
            return;
        }

        // Ensure tunnel task is running
        if !inner.tunnel_task_running {
            inner.tunnel_task_running = true;
            let mgr = self.clone();
            tokio::spawn(async move { mgr.run_tunnel().await; });
        }

        let label = sid.label();
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        let gst_tx = (self.sink_factory)(sid);

        inner.streams.insert(sid, Some(ActiveStream {
            gst_tx: gst_tx.clone(),
            last_consumer: Instant::now(),
            stop_tx,
        }));

        let config = self.config.clone();
        let inner_ref = self.inner.clone();

        tokio::spawn(async move {
            Self::run_stream(sid, config, gst_tx, stop_rx, inner_ref).await;
        });

        info!("Stream {label}: started on demand");
    }

    async fn run_tunnel(&self) {
        loop {
            let any_active = self.inner.lock().unwrap().streams.values().any(|s| s.is_some());
            if !any_active {
                let mut inner = self.inner.lock().unwrap();
                inner.tunnel_task_running = false;
                inner.tunnel = None;
                info!("Tunnel: no active streams, exiting");
                return;
            }

            info!("Tunnel: establishing...");
            let p2p = DahuaP2P::new(&self.config.serial, &self.config.username, &self.config.password)
                .with_server(&self.config.server, self.config.port);

            match p2p.connect_tunnel().await {
                Ok(tunnel) => {
                    let tunnel = Arc::new(tunnel);
                    self.inner.lock().unwrap().tunnel = Some(tunnel.clone());
                    info!("Tunnel: established");

                    loop {
                        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                        let inner = self.inner.lock().unwrap();
                        let any_active = inner.streams.values().any(|s| s.is_some());
                        if !any_active { break; }
                        // Watchdog sets tunnel to None when relay dies — re-establish
                        if inner.tunnel.is_none() {
                            drop(inner);
                            info!("Tunnel: invalidated, re-establishing...");
                            break;
                        }
                    }
                }
                Err(e) => {
                    warn!("Tunnel: connect failed: {e}");
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                }
            }
        }
    }

    async fn run_stream(
        sid: StreamId,
        _config: ChannelConfig,
        gst_tx: std::sync::mpsc::SyncSender<Vec<u8>>,
        mut stop_rx: tokio::sync::watch::Receiver<bool>,
        inner: Arc<StdMutex<Inner>>,
    ) {
        let label = sid.label();
        let mut session_num = 0u32;
        loop {
            if *stop_rx.borrow() { break; }

            let tunnel = loop {
                let t = inner.lock().unwrap().tunnel.clone();
                if let Some(t) = t { break t; }
                tokio::select! {
                    _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => {}
                    _ = stop_rx.changed() => { return; }
                }
            };

            session_num += 1;
            info!("Stream {label}: adding (session #{session_num})...");

            match tunnel.add_channel(sid.channel, sid.stream_type).await {
                Ok(session) => {
                    let mut stream = match CameraStream::new(session) {
                        Ok(s) => s,
                        Err(e) => { warn!("Stream {label}: init: {e}"); continue; }
                    };
                    info!("Stream {label}: streaming");

                    let mut frame_count = 0u64;
                    let mut got_keyframe = false;
                    let watchdog = std::time::Duration::from_secs(15);

                    loop {
                        tokio::select! {
                            result = tokio::time::timeout(watchdog, stream.next_frame()) => {
                                let frame = match result {
                                    Ok(Some(f)) => f,
                                    Ok(None) => break,
                                    Err(_) => {
                                        warn!("Stream {label}: watchdog timeout, reconnecting");
                                        inner.lock().unwrap().tunnel = None;
                                        break;
                                    }
                                };
                                if !got_keyframe {
                                    if !frame.is_keyframe { continue; }
                                    got_keyframe = true;
                                    info!("Stream {label}: first keyframe ({} NALUs)", frame.nalus.len());
                                }
                                frame_count += 1;
                                let mut data = Vec::new();
                                for nalu in &frame.nalus {
                                    data.extend_from_slice(nalu);
                                }
                                let _ = gst_tx.try_send(data);
                                if frame_count % 30 == 0 {
                                    info!("Stream {label}: {frame_count} frames, {} NALUs, kf={}",
                                        frame.nalus.len(), frame.is_keyframe);
                                }
                            }
                            _ = stop_rx.changed() => { break; }
                        }
                    }

                    if *stop_rx.borrow() { break; }
                    // Stream ended (dispatcher died) — invalidate tunnel
                    inner.lock().unwrap().tunnel = None;
                    warn!("Stream {label}: ended after {frame_count} frames, re-adding in 2s...");
                }
                Err(e) => {
                    warn!("Stream {label}: add_channel failed: {e}");
                    // Tunnel is dead — invalidate so run_tunnel re-establishes
                    inner.lock().unwrap().tunnel = None;
                }
            }

            tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_secs(2)) => {}
                _ = stop_rx.changed() => { break; }
            }
        }

        inner.lock().unwrap().streams.insert(sid, None);
        info!("Stream {label}: stopped");
    }

    pub fn stop_idle(&self, timeout_secs: u64) {
        let mut inner = self.inner.lock().unwrap();
        let now = Instant::now();

        for (&sid, slot) in inner.streams.iter_mut() {
            let should_stop = slot.as_ref().map_or(false, |a| {
                now.duration_since(a.last_consumer).as_secs() > timeout_secs
            });
            if should_stop {
                info!("Stream {}: idle for >{timeout_secs}s, stopping", sid.label());
                if let Some(active) = slot.take() {
                    let _ = active.stop_tx.send(true);
                }
            }
        }
    }

    pub fn spawn_idle_checker(self, timeout_secs: u64) {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                self.stop_idle(timeout_secs);
            }
        });
    }

    /// Stop active streams that have no external subscribers.
    /// `has_subscribers` returns true if the given label has at least one consumer.
    pub fn stop_unsubscribed(&self, has_subscribers: &dyn Fn(&str) -> bool) {
        let mut inner = self.inner.lock().unwrap();
        for (&sid, slot) in inner.streams.iter_mut() {
            if slot.is_some() && !has_subscribers(&sid.label()) {
                info!("Stream {}: no subscribers, stopping", sid.label());
                if let Some(active) = slot.take() {
                    let _ = active.stop_tx.send(true);
                }
            }
        }
    }

    /// Periodically stop streams with no external subscribers.
    pub fn spawn_subscriber_checker<F>(self, interval_secs: u64, has_subscribers: F)
    where
        F: Fn(&str) -> bool + Send + Sync + 'static,
    {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(interval_secs)).await;
                self.stop_unsubscribed(&has_subscribers);
            }
        });
    }
}
