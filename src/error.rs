use thiserror::Error;

#[derive(Error, Debug)]
pub enum Error {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("CMOB request failed: status {status} {reason}")]
    CmobFailed { status: u16, reason: String },

    #[error("PTCP handshake failed")]
    PtcpHandshakeFailed,

    #[error("Sub-channel rejected: session {session:#010x}")]
    SubChannelRejected { session: u32 },

    #[error("DH-bin login failed: {0}")]
    LoginFailed(String),

    #[error("No relay server found")]
    NoRelay,

    #[error("Device offline: {0}")]
    DeviceOffline(String),

    #[error("Timeout: {0}")]
    Timeout(String),

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("Parse error: {0}")]
    Parse(String),

    #[error("{0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, Error>;
