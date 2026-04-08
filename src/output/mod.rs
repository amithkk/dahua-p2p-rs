pub mod file;

#[cfg(feature = "web")]
pub mod gst_hls;

#[cfg(feature = "web")]
pub mod web;

#[cfg(any(feature = "web", feature = "rtsp"))]
pub mod manager;

#[cfg(feature = "rtsp")]
pub mod rtsp;

use bytes::Bytes;

/// A video frame produced by the tunnel
#[derive(Debug, Clone)]
pub struct VideoFrame {
    /// H.264 NAL units (with start codes)
    pub nalus: Vec<Bytes>,
    /// Whether this is a keyframe (IDR)
    pub is_keyframe: bool,
}
