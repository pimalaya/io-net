//! # Datagram requests
//!
//! Sockets keeping message boundaries: bound, sent from, and received
//! through a [`NetWait`], with a [`NetFilter`] telling apart the datagrams
//! of sub-protocols sharing one socket.

use core::{
    net::{IpAddr, SocketAddr},
    slice,
};

use alloc::vec::Vec;

use io_free::{
    buffer::Handle,
    pump::Refused,
    vocab::{Request, Yields},
};

use crate::{NetError, wait::NetWait};

/// The most bytes a [`NetFilter`] compares: a STUN transaction ID (RFC
/// 8489).
pub const NET_FILTER_BYTES: usize = 12;

/// Which datagrams a wait takes, as plain data a host or a layer applies
/// without running the coroutine.
///
/// A datagram matches its peer, its first-byte range (RFC 7983 tells STUN,
/// DTLS and SRTP apart so) and its bytes at an offset (a STUN transaction
/// ID). The peer is its address and port only, an IPv6 flow label varying.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NetFilter {
    from: Option<(IpAddr, u16)>,
    first: (u8, u8),
    at: u8,
    len: u8,
    bytes: [u8; NET_FILTER_BYTES],
}

impl NetFilter {
    /// Every datagram.
    pub const ANY: Self = Self {
        from: None,
        first: (0, 255),
        at: 0,
        len: 0,
        bytes: [0; NET_FILTER_BYTES],
    };

    /// Only datagrams from `peer`.
    pub const fn from(mut self, peer: SocketAddr) -> Self {
        self.from = Some((peer.ip(), peer.port()));
        self
    }

    /// Only datagrams whose first byte lies in `low..=high`.
    pub const fn first(mut self, low: u8, high: u8) -> Self {
        self.first = (low, high);
        self
    }

    /// Only datagrams holding `bytes` at offset `at`; panics past
    /// [`NET_FILTER_BYTES`].
    pub fn bytes_at(mut self, at: u8, bytes: &[u8]) -> Self {
        assert!(bytes.len() <= NET_FILTER_BYTES, "filter bytes too long");
        self.at = at;
        self.len = bytes.len() as u8;
        self.bytes[..bytes.len()].copy_from_slice(bytes);
        self
    }

    /// Whether this filter takes every datagram.
    pub fn is_any(&self) -> bool {
        *self == Self::ANY
    }

    /// Whether the datagram `data` from `peer` matches.
    pub fn matches(&self, peer: SocketAddr, data: &[u8]) -> bool {
        if self
            .from
            .is_some_and(|from| from != (peer.ip(), peer.port()))
        {
            return false;
        }

        if self.first != (0, 255) {
            match data.first() {
                Some(byte) if (self.first.0..=self.first.1).contains(byte) => {}
                _ => return false,
            }
        }

        let at = self.at as usize;
        let len = self.len as usize;
        len == 0 || data.get(at..at + len) == Some(&self.bytes[..len])
    }
}

impl Default for NetFilter {
    fn default() -> Self {
        Self::ANY
    }
}

/// What [`NetBind`] replies.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NetBindData {
    /// The bound socket.
    pub handle: Handle,
    /// The address bound, with the port the host picked for port 0.
    pub local: SocketAddr,
}

/// Binds a datagram socket on a local address; replies with its handle and
/// the address bound.
///
/// Never refused: a new socket is in step.
pub enum NetBind {}

impl Request for NetBind {
    type Params = SocketAddr;
    type Output<'a> = Result<NetBindData, NetError>;
}

/// What [`NetSendTo`] asks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NetSendToParams {
    /// The socket to send from.
    pub handle: Handle,
    /// The peer to send to.
    pub peer: SocketAddr,
    /// The datagram, sent as it is.
    pub datagram: Vec<u8>,
}

/// Sends one datagram to a peer, whole or not at all.
///
/// The host hands the buffer back emptied, so sending at packet rate
/// allocates nothing.
pub enum NetSendTo {}

impl Request for NetSendTo {
    type Params = NetSendToParams;
    type Output<'a> = Result<Vec<u8>, NetError>;

    fn handles(ask: &NetSendToParams) -> &[Handle] {
        slice::from_ref(&ask.handle)
    }

    fn refuse<'a>(why: Refused) -> Option<Self::Output<'a>> {
        Some(Err(why.into()))
    }
}

/// Every datagram request: what a coroutine with datagram sockets asks.
pub trait DatagramIo: Yields<NetBind> + Yields<NetSendTo> + Yields<NetWait> {}

impl<V> DatagramIo for V where V: Yields<NetBind> + Yields<NetSendTo> + Yields<NetWait> {}
