//! DH-bin protocol — Dahua binary device control and login.
//!
//! Header (32 bytes, little-endian):
//!   [0]     magic: 0xa0 (request) / 0xb0 (response) / 0xa1 (keepalive)
//!   [1]     version: 0x05
//!   [2:4]   message type: 0x6000
//!   [4:8]   body length
//!   [8:12]  flags/session
//!   [16:20] RPC session (in login response)
//!
//! Login flow:
//!   1. Send empty body → receive "Realm:{realm}\r\nRandom:{random}\r\n"
//!   2. Compute HA1 = MD5(user:realm:password).hex().upper()
//!   3. Compute LoginHash = MD5(user:random:HA1).hex().upper()
//!   4. Send "{user}&&{LoginHash}"

use bytes::Bytes;
use md5::{Digest, Md5};
use tracing::debug;

use crate::config::*;

/// Build a DH-bin request header (32 bytes)
pub fn build_request(body: &[u8], seq: u8) -> Vec<u8> {
    let mut hdr = vec![0u8; DHBIN_HEADER_SIZE];
    hdr[0] = DHBIN_REQUEST_MAGIC;
    hdr[1] = 0x05; // version
    // Type 0x6000 in LE
    hdr[2] = 0x00;
    hdr[3] = 0x60;
    // Body length at offset 4 (LE)
    let len = body.len() as u32;
    hdr[4..8].copy_from_slice(&len.to_le_bytes());
    // Seq info at offset 24-27
    hdr[24] = 0x05;
    hdr[25] = 0x02;
    hdr[26] = 0x09;
    hdr[27] = seq;

    let mut pkt = hdr;
    pkt.extend_from_slice(body);
    pkt
}

/// Build a DH-bin keepalive (0xa1 + 31 zero bytes)
pub fn build_keepalive() -> Vec<u8> {
    let mut pkt = vec![0u8; DHBIN_HEADER_SIZE];
    pkt[0] = DHBIN_KEEPALIVE_MAGIC;
    pkt
}

/// Parsed DH-bin response
#[derive(Debug)]
pub struct DhBinResponse {
    pub magic: u8,
    pub msg_type: u16,
    pub body_len: u32,
    pub session: u32,
    pub rpc_session: u32,
    pub body: Bytes,
}

impl DhBinResponse {
    pub fn parse(data: &[u8]) -> Option<Self> {
        if data.len() < DHBIN_HEADER_SIZE {
            return None;
        }
        Some(Self {
            magic: data[0],
            msg_type: u16::from_le_bytes(data[2..4].try_into().ok()?),
            body_len: u32::from_le_bytes(data[4..8].try_into().ok()?),
            session: u32::from_le_bytes(data[8..12].try_into().ok()?),
            rpc_session: u32::from_le_bytes(data[16..20].try_into().ok()?),
            body: Bytes::copy_from_slice(&data[DHBIN_HEADER_SIZE..]),
        })
    }

    pub fn is_response(&self) -> bool {
        self.magic == DHBIN_RESPONSE_MAGIC
    }
}

/// Perform DH-bin login challenge-response.
///
/// Returns (session_id, rpc_session_id).
pub fn compute_login_hash(
    username: &str,
    password: &str,
    realm: &str,
    random: &str,
) -> String {
    // HA1 = MD5(user:realm:password).hex().upper()
    let ha1 = {
        let mut h = Md5::new();
        h.update(format!("{username}:{realm}:{password}").as_bytes());
        format!("{:X}", h.finalize())
    };

    // LoginHash = MD5(user:random:HA1).hex().upper()
    let login_hash = {
        let mut h = Md5::new();
        h.update(format!("{username}:{random}:{ha1}").as_bytes());
        format!("{:X}", h.finalize())
    };

    debug!("HA1={ha1}, LoginHash={login_hash}");
    login_hash
}

/// Parse the challenge response body: "Realm:{realm}\r\nRandom:{random}\r\n"
pub fn parse_challenge(body: &str) -> Option<(String, String)> {
    let mut realm = None;
    let mut random = None;
    for line in body.split("\r\n") {
        if let Some(val) = line.strip_prefix("Realm:") {
            realm = Some(val.to_string());
        } else if let Some(val) = line.strip_prefix("Random:") {
            random = Some(val.to_string());
        }
    }
    match (realm, random) {
        (Some(r), Some(n)) => Some((r, n)),
        _ => None,
    }
}
