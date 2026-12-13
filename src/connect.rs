//! # Connect requests
//!
//! Streams to open, with where they connect and the application's settings
//! for them.

use alloc::{string::String, vec::Vec};

use io_free::{buffer::Handle, vocab::Request};

use crate::NetError;

/// Where a stream connects.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NetEndpoint {
    /// Plain TCP.
    Tcp {
        /// The host name.
        host: String,
        /// The port.
        port: u16,
    },
    /// TLS over TCP, `host` being the certificate name.
    Tls {
        /// The host name.
        host: String,
        /// The port.
        port: u16,
        /// The protocols offered through ALPN (RFC 7301), most preferred
        /// first; none skips ALPN.
        alpn: Vec<String>,
    },
    /// A local unix socket.
    Unix(
        /// The socket path.
        String,
    ),
}

/// The application's number for a set of TLS settings: trusted
/// certificates, client certificate, provider.
///
/// The host maps each profile to its own settings, and keeps each stream's
/// for a later TLS upgrade. One set is the default, `NetProfile(0)`.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct NetProfile(
    /// The application's own number for the settings.
    pub u32,
);

/// Where a stream connects, and with which settings.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NetConnectTo {
    /// Where the stream connects.
    pub endpoint: NetEndpoint,
    /// The network settings it opens with.
    pub profile: NetProfile,
}

/// Opens a connection to an endpoint as the application's configuration
/// says, through a proxy or not; replies with its handle.
///
/// What libraries ask. A net module may answer it through a coroutine of
/// its own deciding the route, which asks [`NetOpen`]. Never refused: a new
/// stream is in step.
pub enum NetConnect {}

impl Request for NetConnect {
    type Params = NetConnectTo;
    type Output<'a> = Result<Handle, NetError>;
}

/// Opens a stream to the endpoint itself, the pair of
/// [`NetClose`](crate::NetClose); replies with its handle.
///
/// What a net module's coroutine asks once it decided the route; only a
/// plain host serves it. Never refused. A host minting again the number of
/// a closed stream forgets its buffer first ([`HostBuffers::remove`]).
///
/// [`HostBuffers::remove`]: io_free::buffer::HostBuffers::remove
pub enum NetOpen {}

impl Request for NetOpen {
    type Params = NetConnectTo;
    type Output<'a> = Result<Handle, NetError>;
}
