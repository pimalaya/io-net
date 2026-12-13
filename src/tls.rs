//! # TLS requests
//!
//! Open streams to upgrade to TLS, as the client or the server of the
//! handshake.
//!
//! Both refuse while the stream holds unread bytes: they came in plaintext,
//! and read after the handshake they would pass for bytes sent over TLS.

use core::{error::Error, fmt, slice};

use alloc::{string::String, vec::Vec};

use io_free::{buffer::Handle, pump::Refused, vocab::Request};

use crate::NetError;

/// A TLS handshake asked while the stream still held unread bytes.
///
/// [`NetAsk::tls_upgrade`](crate::NetAsk::tls_upgrade) and
/// [`NetAsk::tls_accept`](crate::NetAsk::tls_accept) refuse with it as
/// [`NetError::Failed`]'s source, before the host sees the request
/// (the CVE-2011-0411 class).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TlsUpgradeUnread(
    /// How many bytes were unread.
    pub usize,
);

impl fmt::Display for TlsUpgradeUnread {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TLS upgrade refused: {} plaintext bytes unread", self.0)
    }
}

impl Error for TlsUpgradeUnread {}

/// What [`NetTlsUpgrade`] asks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NetTlsUpgradeParams {
    /// The stream to upgrade.
    pub handle: Handle,
    /// The name the certificate is verified against.
    pub host: String,
    /// The protocols offered through ALPN (RFC 7301), most preferred first;
    /// none skips ALPN.
    pub alpn: Vec<String>,
}

/// Upgrades an open stream to TLS, as the client.
///
/// The host verifies the name asked, never the one it connected to: a proxy
/// layer knows the target, the host does not.
pub enum NetTlsUpgrade {}

impl Request for NetTlsUpgrade {
    type Params = NetTlsUpgradeParams;
    type Output<'a> = Result<(), NetError>;

    fn handles(ask: &NetTlsUpgradeParams) -> &[Handle] {
        slice::from_ref(&ask.handle)
    }

    fn refuse<'a>(why: Refused) -> Option<Self::Output<'a>> {
        Some(Err(why.into()))
    }
}

/// What [`NetTlsAccept`] asks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NetTlsAcceptParams {
    /// The stream to accept TLS on.
    pub handle: Handle,
    /// The protocols accepted through ALPN, most preferred first; none skips
    /// ALPN.
    pub alpn: Vec<String>,
}

/// Accepts TLS on an open stream, as the server.
///
/// The host brings its own certificate and key. In the
/// [`Net`](crate::Net) group, served by the module owning the stream,
/// but out of [`NetIo`](crate::NetIo): a client never accepts TLS.
pub enum NetTlsAccept {}

impl Request for NetTlsAccept {
    type Params = NetTlsAcceptParams;
    type Output<'a> = Result<(), NetError>;

    fn handles(ask: &NetTlsAcceptParams) -> &[Handle] {
        slice::from_ref(&ask.handle)
    }

    fn refuse<'a>(why: Refused) -> Option<Self::Output<'a>> {
        Some(Err(why.into()))
    }
}
