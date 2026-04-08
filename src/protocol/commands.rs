//! 0xf4 text command protocol for Dahua stream control.
//!
//! Format: 32-byte header + CRLF key:value text body
//! Header: [0]=0xf4, [4:8]=body_length (LE)
//! Responses have [3]=0x68

use crate::config::*;

/// Build a 0xf4 command packet
pub fn build_command(text: &str) -> Vec<u8> {
    let body = text.as_bytes();
    let mut hdr = vec![0u8; CMD_HEADER_SIZE];
    hdr[0] = CMD_MAGIC;
    let len = body.len() as u32;
    hdr[4..8].copy_from_slice(&len.to_le_bytes());
    let mut pkt = hdr;
    pkt.extend_from_slice(body);
    pkt
}

/// Parse a 0xf4 response, returning the text body
pub fn parse_response(data: &[u8]) -> Option<String> {
    if data.len() < CMD_HEADER_SIZE || data[0] != CMD_MAGIC {
        return None;
    }
    let body_len = u32::from_le_bytes(data[4..8].try_into().ok()?) as usize;
    let body = &data[CMD_HEADER_SIZE..CMD_HEADER_SIZE + body_len.min(data.len() - CMD_HEADER_SIZE)];
    Some(String::from_utf8_lossy(body).to_string())
}

/// Format AddObject command
pub fn add_object(txn_id: u32) -> String {
    format!(
        "TransactionID:{txn_id}\r\n\
         Method:AddObject\r\n\
         ParameterName:Dahua.Device.Network.ControlConnection.Passive\r\n\
         ConnectProtocol:0\r\n\r\n"
    )
}

/// Format AckSubChannel command (sent on VIDEO sub-channel)
pub fn ack_sub_channel(session_id: u32, conn_id: u32) -> String {
    format!(
        "TransactionID:0\r\n\
         Method:GetParameterNames\r\n\
         ParameterName:Dahua.Device.Network.ControlConnection.AckSubChannel\r\n\
         SessionID:{session_id}\r\n\
         ConnectionID:{conn_id}\r\n\
         Encrypt:0\r\n\r\n"
    )
}

/// Format Monitor.General command (sent on CONTROL sub-channel)
pub fn start_monitor(txn_id: u32, channel: u32, conn_id: u32, stream_type: u32) -> String {
    format!(
        "TransactionID:{txn_id}\r\n\
         Method:GetParameterNames\r\n\
         ParameterName:Dahua.Device.Network.Monitor.General\r\n\
         channel:{channel}\r\n\
         state:1\r\n\
         ConnectionID:{conn_id}\r\n\
         stream:{stream_type}\r\n\
         specifictype:0\r\n\r\n"
    )
}

/// Extract ConnectionID from AddObjectResponse text
pub fn parse_connection_id(text: &str) -> Option<u32> {
    for line in text.lines() {
        let line = line.trim();
        if let Some(val) = line.strip_prefix("ConnectionID:") {
            return val.trim().parse().ok();
        }
    }
    None
}
