//! CMOB HTTP-over-UDP client.
//!
//! All packets prefixed with "NF" (0x4e46).
//! Uses WSSE auth headers.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

use regex::Regex;
use tokio::net::UdpSocket;
use tracing::{debug, warn};

use crate::config::CMOB_PREFIX;
use crate::error::{Error, Result};
use crate::protocol::wsse;

/// Parsed CMOB response
#[derive(Debug, Clone)]
pub struct CmobResponse {
    pub status: u16,
    pub reason: String,
    pub body: String,
    pub fields: HashMap<String, String>,
    pub raw: String,
}

/// CMOB HTTP-over-UDP client with WSSE authentication
pub struct CmobClient {
    pub ak: String,
    pub sk: String,
    pub realm: String,
}

impl CmobClient {
    /// Create a new CMOB client. Auto-detects realm from AK.
    pub fn new(ak: &str, sk: &str) -> Self {
        let realm = if ak.contains('\\') {
            String::new()
        } else {
            crate::config::REALM_DHP2P.to_string()
        };
        Self {
            ak: ak.to_string(),
            sk: sk.to_string(),
            realm,
        }
    }

    /// Create with explicit realm
    pub fn with_realm(ak: &str, sk: &str, realm: &str) -> Self {
        Self {
            ak: ak.to_string(),
            sk: sk.to_string(),
            realm: realm.to_string(),
        }
    }

    /// Send a CMOB HTTP request over UDP.
    ///
    /// If `sock` is provided, uses that socket (important for relay session binding).
    /// Otherwise creates a temporary socket.
    pub async fn request(
        &self,
        addr: SocketAddr,
        method: &str,
        path: &str,
        body: &str,
        extra_headers: &str,
        timeout: Duration,
        retries: u32,
        sock: Option<&UdpSocket>,
    ) -> Result<CmobResponse> {
        let (auth, xwsse) = wsse::wsse_headers(&self.ak, &self.sk, &self.realm);
        let cseq: u32 = rand::random::<u32>() % 100_000;

        let mut http = format!(
            "{method} {path} HTTP/1.1\r\n\
             Host: cmob\r\n\
             CMOB-Version: 3.0\r\n\
             CSeq: {cseq}\r\n\
             Authorization: {auth}\r\n\
             X-WSSE: {xwsse}\r\n"
        );
        if !extra_headers.is_empty() {
            http.push_str(extra_headers);
        }
        if !body.is_empty() {
            http.push_str(&format!("Content-Length: {}\r\n", body.len()));
        }
        http.push_str("\r\n");
        http.push_str(body);

        // Prefix with "NF"
        let mut pkt = Vec::with_capacity(2 + http.len());
        pkt.extend_from_slice(CMOB_PREFIX);
        pkt.extend_from_slice(http.as_bytes());

        // Use provided socket or create temporary
        let temp_sock;
        let socket = match sock {
            Some(s) => s,
            None => {
                temp_sock = UdpSocket::bind("0.0.0.0:0").await?;
                &temp_sock
            }
        };

        for attempt in 1..=retries {
            debug!("[>] {method} {path} → {addr} (attempt {attempt}/{retries}, {}B)", pkt.len());
            socket.send_to(&pkt, addr).await?;

            let mut buf = vec![0u8; 4096];
            match tokio::time::timeout(timeout, socket.recv_from(&mut buf)).await {
                Ok(Ok((n, from))) => {
                    let resp = Self::parse(&buf[..n]);
                    debug!("[<] {} from {from} ({n}B)", resp.status);

                    // If 100 Trying, wait for final response
                    if resp.status == 100 {
                        debug!("[*] Got 100 Trying, waiting for final response...");
                        match tokio::time::timeout(
                            Duration::from_secs(30),
                            socket.recv_from(&mut buf),
                        )
                        .await
                        {
                            Ok(Ok((n2, from2))) => {
                                let resp2 = Self::parse(&buf[..n2]);
                                debug!("[<] {} from {from2} ({n2}B)", resp2.status);
                                return Ok(resp2);
                            }
                            _ => {
                                warn!("Timeout after 100 Trying");
                                return Ok(resp);
                            }
                        }
                    }

                    return Ok(resp);
                }
                Ok(Err(e)) => return Err(e.into()),
                Err(_) => {
                    debug!("[!] Timeout");
                    continue;
                }
            }
        }

        Err(Error::Timeout(format!("{method} {path}")))
    }

    /// Parse a CMOB response (strip NF prefix if present, parse HTTP)
    fn parse(data: &[u8]) -> CmobResponse {
        let data = if data.starts_with(CMOB_PREFIX) {
            &data[2..]
        } else {
            data
        };
        let text = String::from_utf8_lossy(data).to_string();

        let mut resp = CmobResponse {
            status: 0,
            reason: String::new(),
            body: String::new(),
            fields: HashMap::new(),
            raw: text.clone(),
        };

        if !text.contains("HTTP/") {
            return resp;
        }

        // Parse status line
        let parts: Vec<&str> = text.splitn(3, ' ').collect();
        if parts.len() > 1 {
            resp.status = parts[1].parse().unwrap_or(0);
        }
        if parts.len() > 2 {
            resp.reason = parts[2].split("\r\n").next().unwrap_or("").to_string();
        }

        // Parse body
        if let Some(idx) = text.find("\r\n\r\n") {
            resp.body = text[idx + 4..].to_string();

            // Extract XML-like fields: <Key>Value</Key>
            // Can't use backreferences in rust regex, so match open/close separately
            let re = Regex::new(r"<(\w+)>([^<]*)</(\w+)>").unwrap();
            for cap in re.captures_iter(&resp.body) {
                if cap[1] == cap[3] {
                    resp.fields.insert(cap[1].to_string(), cap[2].to_string());
                }
            }
        }

        resp
    }
}
