//! DHAV video container parser and H.264 NALU extraction.
//!
//! Based on ffmpeg's libavformat/dhav.c (Paul B Mahol).
//!
//! DHAV frame layout:
//!   [0:4]   "DHAV" magic
//!   [4]     type: 0xfd=video(I), 0xfc=video(P), 0xf0=audio, 0xf1=skip
//!   [5]     subtype
//!   [6]     channel
//!   [7]     frame_subnumber
//!   [8:12]  frame_number (LE u32)
//!   [12:16] frame_length (LE u32) — includes header + data + 8-byte footer
//!   [16:20] date (LE u32)
//!   [20:22] timestamp (LE u16)
//!   [22]    ext_length — number of extension bytes following
//!   [23]    checksum
//!   [24 .. 24+ext_length]  extension TLVs (0x80=res, 0x81=codec, etc.)
//!   [24+ext_length .. frame_length-8]  H.264/audio data
//!   [frame_length-8 .. frame_length-4] "dhav" footer magic
//!   [frame_length-4 .. frame_length]   back-pointer (LE u32)

use bytes::{Bytes, BytesMut, BufMut};

use crate::config::*;

/// A parsed video frame
#[derive(Debug, Clone)]
pub struct DhavFrame {
    /// Raw H.264 data only (header and footer stripped)
    pub data: Bytes,
    /// Whether this frame contains a keyframe (SPS/PPS/IDR)
    pub is_keyframe: bool,
    /// DHAV type: 0xfd = I-frame, 0xfc = P-frame
    pub frame_type: u8,
}

/// DHAV stream parser — accumulates data and emits complete frames
pub struct DhavParser {
    buf: BytesMut,
}

impl DhavParser {
    pub fn new() -> Self {
        Self {
            buf: BytesMut::with_capacity(65536),
        }
    }

    /// Feed raw data from a 0xbc packet (after stripping the 32-byte 0xbc header).
    /// Returns any complete DHAV frames found.
    pub fn feed(&mut self, data: &[u8]) -> Vec<DhavFrame> {
        self.buf.put_slice(data);
        let mut frames = Vec::new();

        loop {
            // Look for DHAV magic
            let pos = match find_subsequence(&self.buf, DHAV_MAGIC) {
                Some(p) => p,
                None => break,
            };

            // Discard bytes before DHAV magic
            if pos > 0 {
                let _ = self.buf.split_to(pos);
            }

            // Need at least 24 bytes for the fixed DHAV header
            if self.buf.len() < 24 {
                break;
            }

            // frame_length at offset 12 (LE u32) — total including header + data + 8-byte footer
            let frame_length =
                u32::from_le_bytes(self.buf[12..16].try_into().unwrap_or([0; 4])) as usize;

            if frame_length < 32 || frame_length > 10_000_000 {
                // Invalid — skip this DHAV magic and look for next
                let _ = self.buf.split_to(4);
                continue;
            }

            if self.buf.len() < frame_length {
                // Incomplete frame — wait for more data
                break;
            }

            let frame_data = self.buf.split_to(frame_length).freeze();

            let frame_type = frame_data[4];

            // Skip non-video frames (0xf1 = metadata, 0xf0 = audio)
            if frame_type == 0xf1 || frame_type == 0xf0 {
                continue;
            }

            // ext_length at offset 22
            let ext_length = frame_data[22] as usize;

            // Data region: after fixed header (24) + extensions, before 8-byte footer
            let data_start = 24 + ext_length;
            let data_end = frame_length.saturating_sub(8); // exclude "dhav" + back_ptr

            if data_start >= data_end || data_end > frame_data.len() {
                continue;
            }

            let h264_data = frame_data.slice(data_start..data_end);

            // 0xfd = I-frame (keyframe), 0xfc = P-frame
            let is_keyframe = frame_type == 0xfd;

            frames.push(DhavFrame {
                data: h264_data,
                is_keyframe,
                frame_type,
            });
        }

        frames
    }

    /// Extract H.264 NAL units from a DHAV frame's data portion.
    /// Scans for 00 00 00 01 start codes.
    pub fn extract_h264(frame: &DhavFrame) -> Vec<Bytes> {
        extract_nalus(&frame.data)
    }
}

/// Find a subsequence in a byte slice
fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Extract all H.264 NAL units (with start codes) from raw H.264 data
fn extract_nalus(data: &[u8]) -> Vec<Bytes> {
    let mut nalus = Vec::new();
    let mut positions = Vec::new();

    // Find all start code positions
    for i in 0..data.len().saturating_sub(3) {
        if data[i..i + 4] == [0, 0, 0, 1] {
            positions.push(i);
        }
    }

    // Extract each NALU
    for (idx, &start) in positions.iter().enumerate() {
        let end = if idx + 1 < positions.len() {
            positions[idx + 1]
        } else {
            data.len()
        };
        nalus.push(Bytes::copy_from_slice(&data[start..end]));
    }

    nalus
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_nalus() {
        let data = [
            0, 0, 0, 1, 0x67, 0x01, 0x02, // SPS
            0, 0, 0, 1, 0x68, 0x03, 0x04, // PPS
            0, 0, 0, 1, 0x65, 0x05, 0x06, // IDR
        ];
        let nalus = extract_nalus(&data);
        assert_eq!(nalus.len(), 3);
        assert_eq!(nalus[0][4] & 0x1F, 7); // SPS
        assert_eq!(nalus[1][4] & 0x1F, 8); // PPS
        assert_eq!(nalus[2][4] & 0x1F, 5); // IDR
    }

    #[test]
    fn test_dhav_frame_parsing() {
        // Build a minimal DHAV frame: header(24) + ext(0) + h264 data + footer(8)
        let h264 = [0, 0, 0, 1, 0x67, 0xAA, 0xBB]; // SPS NALU
        let frame_len: u32 = (24 + 0 + h264.len() + 8) as u32;

        let mut frame = Vec::new();
        frame.extend_from_slice(b"DHAV");          // magic
        frame.push(0xfd);                           // type (I-frame)
        frame.push(0x00);                           // subtype
        frame.push(0x00);                           // channel
        frame.push(0x00);                           // frame_subnumber
        frame.extend_from_slice(&0u32.to_le_bytes()); // frame_number
        frame.extend_from_slice(&frame_len.to_le_bytes()); // frame_length
        frame.extend_from_slice(&0u32.to_le_bytes()); // date
        frame.extend_from_slice(&0u16.to_le_bytes()); // timestamp
        frame.push(0x00);                           // ext_length
        frame.push(0x00);                           // checksum
        frame.extend_from_slice(&h264);             // H.264 data
        frame.extend_from_slice(b"dhav");           // footer magic
        frame.extend_from_slice(&frame_len.to_le_bytes()); // back pointer

        let mut parser = DhavParser::new();
        let frames = parser.feed(&frame);

        assert_eq!(frames.len(), 1);
        assert!(frames[0].is_keyframe);
        assert_eq!(frames[0].data.as_ref(), &h264);

        let nalus = DhavParser::extract_h264(&frames[0]);
        assert_eq!(nalus.len(), 1);
        assert_eq!(nalus[0][4] & 0x1F, 7); // SPS
    }
}
