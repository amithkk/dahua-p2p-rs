//! Dahua P2P camera tunnel library.
//!
//! Connects to Dahua/CP Plus cameras through the InstaOn P2P relay
//! infrastructure. Reverse-engineered from gCMOB 3.3.4.
//!
//! # Example
//! ```no_run
//! use dahua_p2p::{DahuaP2P, StreamType};
//!
//! #[tokio::main]
//! async fn main() -> anyhow::Result<()> {
//!     let p2p = DahuaP2P::new("1908011801011240", "admin", "admin@123");
//!     let mut stream = p2p.connect(1, StreamType::Main).await?;
//!     while let Some(frame) = stream.next_frame().await {
//!         println!("Frame: {} NALUs, keyframe={}", frame.nalus.len(), frame.is_keyframe);
//!     }
//!     Ok(())
//! }
//! ```

pub mod config;
pub mod error;
pub mod protocol;
pub mod tunnel;
pub mod output;


pub use error::{Error, Result};
pub use tunnel::session::{StreamType, Tunnel};
use tunnel::session;
use protocol::dhav::DhavParser;
use output::VideoFrame;

/// Main entry point for the Dahua P2P tunnel.
pub struct DahuaP2P {
    serial: String,
    username: String,
    password: String,
    server: String,
    port: u16,
}

impl DahuaP2P {
    pub fn new(serial: &str, username: &str, password: &str) -> Self {
        Self {
            serial: serial.to_string(),
            username: username.to_string(),
            password: password.to_string(),
            server: config::DEFAULT_P2P_SERVER.to_string(),
            port: config::DEFAULT_P2P_PORT,
        }
    }

    pub fn with_server(mut self, server: &str, port: u16) -> Self {
        self.server = server.to_string();
        self.port = port;
        self
    }

    /// Discover P2P infrastructure for this device.
    pub async fn discover(&self) -> Result<tunnel::discovery::InfrastructureInfo> {
        let p2p_cmob = protocol::cmob::CmobClient::new(&config::P2P_AK, &config::P2P_SK);
        let relay_cmob = protocol::cmob::CmobClient::new(&config::RELAY_AK, &config::RELAY_SK);
        tunnel::discovery::discover(&p2p_cmob, &relay_cmob, &self.server, self.port, &self.serial).await
    }

    /// Establish a shared tunnel to the device.
    /// Then call `tunnel.add_channel()` for each camera channel.
    pub async fn connect_tunnel(&self) -> Result<Tunnel> {
        session::establish_tunnel(
            &self.serial, &self.username, &self.password,
            &self.server, self.port,
        ).await
    }

    /// Convenience: connect a single channel (creates tunnel + adds channel).
    pub async fn connect(
        &self,
        channel: u32,
        stream_type: StreamType,
    ) -> Result<CameraStream> {
        let tunnel = self.connect_tunnel().await?;
        let session = tunnel.add_channel(channel, stream_type).await?;
        CameraStream::new(session)
    }
}

/// An active camera stream yielding video frames.
pub struct CameraStream {
    session: session::CameraSession,
    parser: DhavParser,
    pending: std::collections::VecDeque<VideoFrame>,
    /// Sub-channel byte stream buffer. DH-bin messages are framed within.
    stream_buf: bytes::BytesMut,
}

impl CameraStream {
    pub fn new(session: session::CameraSession) -> Result<Self> {
        Ok(Self {
            session,
            parser: DhavParser::new(),
            pending: std::collections::VecDeque::new(),
            stream_buf: bytes::BytesMut::with_capacity(65536),
        })
    }

    /// Access the raw video receiver.
    pub fn raw_video_rx(&mut self) -> &mut tokio::sync::mpsc::Receiver<bytes::Bytes> {
        &mut self.session.video_rx
    }

    /// Get the next video frame. Returns None when the stream ends.
    pub async fn next_frame(&mut self) -> Option<VideoFrame> {
        loop {
            if let Some(frame) = self.pending.pop_front() {
                return Some(frame);
            }

            self.parse_dhbin_messages();

            if let Some(frame) = self.pending.pop_front() {
                return Some(frame);
            }

            let data = match self.session.video_rx.recv().await {
                Some(d) => d,
                None => {
                    tracing::warn!("[STREAM] video_rx closed — stream ended");
                    return None;
                }
            };
            self.stream_buf.extend_from_slice(&data);
        }
    }

    fn is_dhbin_magic(b: u8) -> bool {
        matches!(b, 0xbc | 0xf4 | 0xa0 | 0xb0 | 0xa1 | 0xf6)
    }

    /// Parse DH-bin messages from stream_buf. Skips invalid bytes silently.
    fn parse_dhbin_messages(&mut self) {
        loop {
            if self.stream_buf.len() < config::DHBIN_HEADER_SIZE {
                break;
            }

            let magic = self.stream_buf[0];
            let body_len = u32::from_le_bytes(
                self.stream_buf[4..8].try_into().unwrap_or([0; 4])
            ) as usize;
            let total_len = config::DHBIN_HEADER_SIZE + body_len;

            // Invalid header — skip bytes until we find a valid one
            if !Self::is_dhbin_magic(magic) || body_len > 500_000 {
                let mut skipped = 0usize;
                while self.stream_buf.len() >= config::DHBIN_HEADER_SIZE {
                    let m = self.stream_buf[0];
                    let bl = u32::from_le_bytes(
                        self.stream_buf[4..8].try_into().unwrap_or([0; 4])
                    ) as usize;
                    if Self::is_dhbin_magic(m) && bl < 500_000 {
                        break;
                    }
                    let _ = self.stream_buf.split_to(1);
                    skipped += 1;
                }
                if skipped > 0 {
                    if skipped > 64 {
                        tracing::warn!("[STREAM] resync: skipped {skipped}B");
                    }
                    self.parser = DhavParser::new();
                }
                continue;
            }

            if self.stream_buf.len() < total_len {
                if self.stream_buf.len() > 65536 && total_len > self.stream_buf.len() + 32768 {
                    let flushed = self.stream_buf.len();
                    self.stream_buf.clear();
                    self.parser = DhavParser::new();
                    tracing::warn!("[STREAM] stalled: flushed {flushed}B");
                    continue;
                }
                break; // Wait for more data
            }

            // Extract complete DH-bin message
            let msg = self.stream_buf.split_to(total_len);

            if magic == config::VIDEO_MAGIC {
                // 0xbc video message — body is DHAV data
                let body = &msg[config::DHBIN_HEADER_SIZE..];
                let frames = self.parser.feed(body);
                for frame in frames {
                    let nalus = DhavParser::extract_h264(&frame);
                    if !nalus.is_empty() {
                        self.pending.push_back(VideoFrame {
                            nalus,
                            is_keyframe: frame.is_keyframe,
                        });
                    }
                }
            }
            // Non-video messages (0xf4, 0xa1, etc.) silently consumed
        }
    }
}
