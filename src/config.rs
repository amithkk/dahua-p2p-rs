use std::sync::LazyLock;

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

/// P2P Access Key (for device endpoints — no backslash, uses DHP2P realm)
pub static P2P_AK: LazyLock<String> = LazyLock::new(|| {
    env_or("DAHUA_P2P_AK", "89d61b61dc9a69fdcc03e4ff3a3be2f5")
});
/// P2P Secret Key
pub static P2P_SK: LazyLock<String> = LazyLock::new(|| {
    env_or("DAHUA_P2P_SK", "993c7d7c95542c684c30ff9a9b831249")
});

/// Relay Access Key (has backslash — realm is cleared)
pub static RELAY_AK: LazyLock<String> = LazyLock::new(|| {
    env_or("DAHUA_RELAY_AK", "default\\eed3c2ab2e7211e8ac11bc305bc8d849")
});
/// Relay Secret Key
pub static RELAY_SK: LazyLock<String> = LazyLock::new(|| {
    env_or("DAHUA_RELAY_SK", "f248cba82e7211e8ac11bc305bc8d849")
});

/// WSSE realm for P2P endpoints (from DHP2P_SALT array in libEasy4IpComponent.so)
pub const REALM_DHP2P: &str = "DHP2P";

/// Default P2P server
pub const DEFAULT_P2P_SERVER: &str = "instaonserver.com";
pub const DEFAULT_P2P_PORT: u16 = 8800;

/// Default relay server port
pub const DEFAULT_RELAY_PORT: u16 = 8900;

/// User service port (returned by p2psrv but typically this)
pub const DEFAULT_US_PORT: u16 = 8803;

/// Default P2P client port used in sub-channel init
pub const P2P_CLIENT_PORT: u16 = 25001;

// --- CMOB ---

/// CMOB packet prefix
pub const CMOB_PREFIX: &[u8; 2] = b"NF";

// --- PTCP ---

/// PTCP magic header
pub const PTCP_MAGIC: &[u8; 4] = b"PTCP";
/// PTCP header size (bytes)
pub const PTCP_HEADER_SIZE: usize = 24;
/// PTCP SYN flag
pub const PTCP_FLAG_SYN: u16 = 0x0002;
/// PTCP SYN option bytes (MSS indicator)
pub const PTCP_SYN_OPTION: &[u8; 4] = &[0x00, 0x03, 0x01, 0x00];
/// PTCP maximum segment size for data
pub const PTCP_MSS: usize = 1300;

// --- Sub-channel types ---

pub const SUBCHAN_INIT: u8 = 0x11;
pub const SUBCHAN_ACK: u8 = 0x12;
pub const SUBCHAN_DATA: u8 = 0x10;
pub const SUBCHAN_KEEPALIVE: u8 = 0x13;
/// Sub-channel header size: type(1) + len(3) + session(4) + flags(4)
pub const SUBCHAN_HEADER_SIZE: usize = 12;

// --- DH-bin ---

/// DH-bin request magic
pub const DHBIN_REQUEST_MAGIC: u8 = 0xa0;
/// DH-bin response magic
pub const DHBIN_RESPONSE_MAGIC: u8 = 0xb0;
/// DH-bin keepalive magic
pub const DHBIN_KEEPALIVE_MAGIC: u8 = 0xa1;
/// DH-bin header size
pub const DHBIN_HEADER_SIZE: usize = 32;

// --- 0xf4 command protocol ---

pub const CMD_MAGIC: u8 = 0xf4;
pub const CMD_RESPONSE_FLAG: u8 = 0x68; // byte 3 = 0x68 in responses
pub const CMD_HEADER_SIZE: usize = 32;

// --- Video ---

/// 0xbc video data header magic
pub const VIDEO_MAGIC: u8 = 0xbc;
pub const VIDEO_HEADER_SIZE: usize = 32;
/// DHAV container magic
pub const DHAV_MAGIC: &[u8; 4] = b"DHAV";

// --- Keepalive intervals ---

/// Keepalive interval in seconds
pub const KEEPALIVE_INTERVAL_SECS: u64 = 5;
