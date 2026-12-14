#![no_std]
#![cfg_attr(docsrs, feature(doc_cfg))]

//! # io-net
//!
//! The network requests of [io-free] coroutines: streams to open, read,
//! write, upgrade to TLS and close, datagram sockets, and the wait a push
//! protocol loops on. The requests only: a host performs them (io-net-std,
//! say), a layer answers them as a coroutine (io-socks, io-http).
//!
//! Every request belongs to the [`Net`] group and to the slot [`NetSlot`],
//! so one module owns every handle. A coroutine asks them through
//! [`NetAsk`] on its [`Io`] token, bound by the requests it needs
//! ([`NetIo`], or [`Yields`]); a host answers them through [`NetAnswer`]
//! and [`Answer`]'s own calls.
//!
//! Opening a stream is in [`connect`], TLS in [`tls`], the multi-handle wait
//! in [`wait`] and sockets keeping message boundaries in [`datagram`].
//!
//! ## Requests own, replies borrow
//!
//! A write carries its bytes in chunks of at most [`NET_WRITE_CHUNK`]. A
//! read's reply borrows the host's buffer for the stream, seen inside one
//! closure. [`NetAsk::read_until`] folds a peek at the bytes already
//! unread into its first read: the host sees the read only when nothing is
//! unread.
//!
//! ## A run dropped mid-command
//!
//! A pump refuses every request on a stream out of step, and past the
//! streams one run may touch ([`Refused`]). A stream request reads the
//! refusal as a lost connection: [`NetError::Failed`] whose source is
//! [`NetOutOfStep`] or [`NetTooManyStreams`]. The session closes the stream,
//! which clears its mark, and opens a new one. Connects, binds and closes
//! are never refused.
//!
//! ## Layers
//!
//! Each request passes one level down ([`Forward`]). A forwarded read takes
//! the bytes unread below before reading, a forwarded wait ends at once on
//! them, and a TLS upgrade is refused while any byte is unread, at every
//! level.
//!
//! ## Push protocols
//!
//! A protocol driven by events (unsolicited datagrams, many timers, several
//! sub-protocols on one socket, as in WebRTC) runs on the same pull core,
//! one request at a time: [`datagram`] holds sockets keeping message
//! boundaries, [`wait`] the one request such a coroutine loops on.
//!
//! [`NetAsk::wait`] ends at the first of a datagram or a stream's bytes on
//! up to [`NET_WAIT_HANDLES`] handles, a deadline on the host's clock, or a
//! notification from the application, which is no interruption.
//!
//! Each wake carries the host's clock, so the coroutine keeps its timers as
//! values and asks the wait again with its earliest deadline: nothing stays
//! in flight to cancel. A datagram reaches it whole and alone, what it
//! leaves unconsumed dropped with it. A stream's unread bytes end the next
//! wait at once, answered by the pump unseen by the host, so without its
//! clock.
//!
//! A [`NetFilter`] tells apart, as plain data, the datagrams of
//! sub-protocols sharing a socket (peer, first-byte range as in RFC 7983,
//! bytes at an offset such as a STUN transaction ID), for a host or a layer
//! to apply without running the coroutine.
//!
//! [io-free]: https://docs.rs/io-free
//! [`Answer`]: io_free::pump::Answer
//! [`Forward`]: io_free::forward::Forward
//! [`Io`]: io_free::io::Io
//! [`NET_WAIT_HANDLES`]: wait::NET_WAIT_HANDLES
//! [`NetFilter`]: datagram::NetFilter
//! [`Refused`]: io_free::pump::Refused
//! [`Yields`]: io_free::vocab::Yields

extern crate alloc;

pub mod connect;
pub mod datagram;
mod forward;
pub mod tls;
pub mod wait;

use core::{error::Error, fmt, future::Future, mem, net::SocketAddr, slice, time::Duration};

use alloc::{string::String, sync::Arc, vec::Vec};

use io_free::{
    buffer::{Handle, HostBuffers, ReadBufferFull, ReadView},
    driver::{PeekOrRead, Yielding},
    io::{AsIs, Io},
    pump::{Answer, Refused, Viewed},
    slot::Route,
    vocab,
    vocab::{Fallible, Lend, Request, Vocab, Yields},
};

use crate::{
    connect::{NetConnect, NetConnectTo, NetEndpoint, NetOpen, NetProfile},
    datagram::{NetBind, NetBindData, NetSendTo, NetSendToParams},
    tls::{NetTlsAccept, NetTlsAcceptParams, NetTlsUpgrade, NetTlsUpgradeParams, TlsUpgradeUnread},
    wait::{NetWait, NetWaitFor, NetWake, wake_reply},
};

/// The most bytes one write request carries.
///
/// A large write is copied into requests of at most this size, so it never
/// holds more than one chunk of copy at a time.
pub const NET_WRITE_CHUNK: usize = 64 * 1024;

/// The future of a network request whose reply is handed over as is.
pub type NetYielding<V, Q, T> = Yielding<V, Q, AsIs<Result<T, NetError>>>;

/// The slot of every network request: one module owns every handle.
pub enum NetSlot {}

/// Why a network request failed.
///
/// The host answers every variant but [`NetError::Eof`], which
/// [`NetAsk::read_until`] raises. A release may add a variant: match it with a
/// wildcard arm.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum NetError {
    /// A deadline of the host passed: a read's timeout before any byte, or a
    /// connect, TLS or write deadline.
    TimedOut,
    /// The host interrupted the request: the coroutine stops at once.
    ///
    /// The read consumed nothing. Whether the stream stays usable is the
    /// protocol's to say: mid-exchange, it does not.
    Interrupted,
    /// The stream's read buffer reached its limit.
    BufferFull(ReadBufferFull),
    /// The stream ended before the read completed.
    Eof,
    /// The host's own error, whole: it is this error's source.
    Failed(Arc<dyn Error + Send + Sync>),
}

impl NetError {
    /// Wraps the host's own error, keeping its source chain.
    pub fn failed(err: impl Error + Send + Sync + 'static) -> Self {
        Self::Failed(Arc::new(err))
    }
}

impl fmt::Display for NetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimedOut => f.write_str("Network request timed out"),
            Self::Interrupted => f.write_str("Network request interrupted by the host"),
            Self::BufferFull(_) => f.write_str("Network read buffer full"),
            Self::Eof => f.write_str("Stream ended before the read completed"),
            Self::Failed(_) => f.write_str("Network request failed"),
        }
    }
}

impl Error for NetError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::BufferFull(err) => Some(err),
            Self::Failed(err) => Some(&**err),
            _ => None,
        }
    }
}

impl From<ReadBufferFull> for NetError {
    fn from(err: ReadBufferFull) -> Self {
        Self::BufferFull(err)
    }
}

impl From<Refused> for NetError {
    fn from(why: Refused) -> Self {
        match why {
            Refused::OutOfStep => Self::failed(NetOutOfStep),
            Refused::TooManyStreams => Self::failed(NetTooManyStreams),
        }
    }
}

/// A stream request refused because a run before was dropped mid-command.
///
/// Built from [`Refused::OutOfStep`] as [`NetError::Failed`]'s source,
/// unseen by the host: a reply of the dropped run may still be on the
/// stream, so the session closes it and opens a new one. Requests on other
/// streams, and connects, go through.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NetOutOfStep;

impl fmt::Display for NetOutOfStep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Stream out of step after a run dropped mid-command")
    }
}

impl Error for NetOutOfStep {}

/// A stream request refused because its run already touches the most open
/// streams a pump keeps track of
/// ([`RUN_STREAMS`](io_free::pump::RUN_STREAMS)).
///
/// Built from [`Refused::TooManyStreams`] as [`NetError::Failed`]'s source,
/// unseen by the host: dropped, the run could not mark that stream out of
/// step. Closing a stream makes room.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NetTooManyStreams;

impl fmt::Display for NetTooManyStreams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Too many open streams in one run")
    }
}

impl Error for NetTooManyStreams {}

/// What [`NetRead`] asks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NetReadParams {
    /// The stream to read.
    pub handle: Handle,
    /// How long to wait for a first byte; `None` waits as long as it takes.
    pub timeout: Option<Duration>,
}

/// Reads more bytes into the host's buffer; replies with every unread byte.
///
/// Past the timeout with no byte, the host answers [`NetError::TimedOut`]. A
/// zero timeout takes only what already came, arming no timer: the buffer's
/// unread bytes do not count, so a coroutine asking peeks first.
pub enum NetRead {}

impl Request for NetRead {
    type Params = NetReadParams;
    type Output<'a> = Result<ReadView<'a>, NetError>;

    fn handles(ask: &NetReadParams) -> &[Handle] {
        slice::from_ref(&ask.handle)
    }

    fn refuse<'a>(why: Refused) -> Option<Self::Output<'a>> {
        Some(Err(why.into()))
    }
}

/// What [`NetWrite`] asks.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NetWriteParams {
    /// The stream to write.
    pub handle: Handle,
    /// The chunk, at most [`NET_WRITE_CHUNK`] bytes.
    pub bytes: Vec<u8>,
}

/// Writes a chunk of at most [`NET_WRITE_CHUNK`] bytes.
pub enum NetWrite {}

impl Request for NetWrite {
    type Params = NetWriteParams;
    type Output<'a> = Result<(), NetError>;

    fn handles(ask: &NetWriteParams) -> &[Handle] {
        slice::from_ref(&ask.handle)
    }

    fn refuse<'a>(why: Refused) -> Option<Self::Output<'a>> {
        Some(Err(why.into()))
    }
}

/// Closes a stream; its unread bytes and its out-of-step mark go with it.
///
/// Never refused: closing a stream out of step is how a session recovers.
/// The pump forgets the stream's buffer as it hands the close out
/// ([`HostBuffers::remove`]), whatever the host answers.
///
/// [`HostBuffers::remove`]: io_free::buffer::HostBuffers::remove
pub enum NetClose {}

impl Request for NetClose {
    type Params = Handle;
    type Output<'a> = Result<(), NetError>;

    fn closes(ask: &Handle) -> Option<Handle> {
        Some(*ask)
    }
}

/// Every stream request: what a host moving bytes answers.
pub trait NetIo:
    Yields<NetRead> + Yields<NetWrite> + Yields<NetConnect> + Yields<NetTlsUpgrade> + Yields<NetClose>
{
}

impl<V> NetIo for V where
    V: Yields<NetRead>
        + Yields<NetWrite>
        + Yields<NetConnect>
        + Yields<NetTlsUpgrade>
        + Yields<NetClose>
{
}

/// The stream requests with [`NetOpen`] in place of [`NetConnect`]: what a
/// net module's coroutine deciding a connection's route asks.
///
/// Bounded by it alone, that coroutine cannot ask [`NetConnect`], which
/// would reach its own module's coroutine again, and again.
pub trait NetOpenIo:
    Yields<NetRead> + Yields<NetWrite> + Yields<NetOpen> + Yields<NetTlsUpgrade> + Yields<NetClose>
{
}

impl<V> NetOpenIo for V where
    V: Yields<NetRead>
        + Yields<NetWrite>
        + Yields<NetOpen>
        + Yields<NetTlsUpgrade>
        + Yields<NetClose>
{
}

vocab! {
    Net, NetYield, NetOutput {
        Read(NetRead),
        Write(NetWrite),
        Connect(NetConnect),
        Open(NetOpen),
        TlsUpgrade(NetTlsUpgrade),
        TlsAccept(NetTlsAccept),
        Close(NetClose),
        Bind(NetBind),
        SendTo(NetSendTo),
        Wait(NetWait),
    }
}

/// The [`Net`] group of requests, for a vocabulary entry: every network
/// request, streams and datagram sockets alike.
///
/// Embedded by an entry written `Net(group net_group)`, the macro brought in
/// by `use io_net::net_group;`.
#[macro_export]
macro_rules! net_group {
    (@yield) => { $crate::NetYield };
    (@output $a:lifetime) => { $crate::NetOutput<$a> };
    (@embed $io:tt, $($args:tt)*) => {
        $io::vocab!(@embed $crate::Net, [
            $crate::NetRead,
            $crate::NetWrite,
            $crate::connect::NetConnect,
            $crate::connect::NetOpen,
            $crate::tls::NetTlsUpgrade,
            $crate::tls::NetTlsAccept,
            $crate::NetClose,
            $crate::datagram::NetBind,
            $crate::datagram::NetSendTo,
            $crate::wait::NetWait,
        ], $($args)*);
    };
}

/// Network requests fail with a [`NetError`].
macro_rules! net_fallible {
    ($($q:ty),* $(,)?) => {
        $(
            impl Fallible for $q {
                type Error = NetError;

                fn fail<'a>(err: NetError) -> Self::Output<'a> {
                    Err(err)
                }
            }
        )*
    };
}

net_fallible!(
    NetRead,
    NetWrite,
    NetConnect,
    NetOpen,
    NetTlsUpgrade,
    NetTlsAccept,
    NetClose,
    NetBind,
    NetSendTo,
    NetWait,
);

/// A read lends the stream's unread bytes: the pump answers it from its own
/// buffer when a peek finds some ([`NetAsk::read_until`]), and a host
/// answers it with [`NetAnswer::filled`].
impl Lend for NetRead {
    fn ask(handle: Handle) -> NetReadParams {
        NetReadParams {
            handle,
            timeout: None,
        }
    }

    fn reply<'a>(view: ReadView<'a>) -> Self::Output<'a> {
        Ok(view)
    }

    fn view<'a>(reply: Self::Output<'a>) -> Result<ReadView<'a>, NetError> {
        reply
    }
}

/// Every network request goes to [`NetSlot`].
macro_rules! net_route {
    ($($q:ty),* $(,)?) => {
        $(
            impl Route for $q {
                type Slot = NetSlot;
            }
        )*
    };
}

net_route!(
    NetRead,
    NetWrite,
    NetConnect,
    NetOpen,
    NetTlsUpgrade,
    NetTlsAccept,
    NetClose,
    NetBind,
    NetSendTo,
    NetWait,
);

/// The network requests, asked through the [`Io`] token.
///
/// Implemented for every `Io`: bring it in scope (`use io_net::NetAsk`) and
/// ask `io.read(...)`, `io.connect(...)` and the others; each holds when the
/// vocabulary yields its request.
pub trait NetAsk: Copy {
    /// The vocabulary the token asks over.
    type Vocab: Vocab;

    /// Asks for more bytes; `then` sees every unread byte and says how many
    /// it consumed.
    fn read<F, T>(self, handle: Handle, then: F) -> impl Future<Output = Result<T, NetError>>
    where
        Self::Vocab: Yields<NetRead>,
        F: for<'r> FnOnce(ReadView<'r>) -> T;

    /// Asks for more bytes, failing with [`NetError::TimedOut`] when none
    /// came within `timeout`.
    ///
    /// A zero `timeout` takes only what already came on the stream, not the
    /// buffer's unread bytes: a coroutine asking whether any byte is there
    /// peeks first ([`Io::peek`]).
    fn read_timeout<F, T>(
        self,
        handle: Handle,
        timeout: Duration,
        then: F,
    ) -> impl Future<Output = Result<T, NetError>>
    where
        Self::Vocab: Yields<NetRead>,
        F: for<'r> FnOnce(ReadView<'r>) -> T;

    /// Reads until `then` returns something, failing with [`NetError::Eof`]
    /// when the stream ends first.
    ///
    /// Unread bytes come first, without a read: a peer with nothing more to
    /// send is never waited on. `then` sees the whole view each time, so a
    /// scan resumes from an offset it keeps, or costs n² over small reads.
    fn read_until<F, T>(self, handle: Handle, then: F) -> impl Future<Output = Result<T, NetError>>
    where
        Self::Vocab: Yields<NetRead>,
        F: for<'r> FnMut(ReadView<'r>) -> Option<T>;

    /// Writes every piece, in order, copied in chunks of
    /// [`NET_WRITE_CHUNK`].
    ///
    /// Each chunk is allocated once, at its final size, after the previous
    /// one was answered. Nothing is asked for no byte; the first failed chunk
    /// stops it.
    fn write(self, handle: Handle, pieces: &[&[u8]]) -> impl Future<Output = Result<(), NetError>>
    where
        Self::Vocab: Yields<NetWrite>;

    /// Writes `bytes`, handed to the host as they are when they fit one
    /// chunk.
    ///
    /// Saves the copy of [`Self::write`] for a buffer already owned, such as
    /// a command built in a `Vec`. Larger, it is copied in chunks.
    fn write_owned(
        self,
        handle: Handle,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<(), NetError>>
    where
        Self::Vocab: Yields<NetWrite>;

    /// Closes a stream; the pump forgets its buffer and its out-of-step
    /// mark.
    fn close(self, handle: Handle) -> NetYielding<Self::Vocab, NetClose, ()>
    where
        Self::Vocab: Yields<NetClose>;

    /// Opens a connection to `endpoint` as the configuration says, with the
    /// TLS settings of `profile`.
    fn connect(
        self,
        endpoint: NetEndpoint,
        profile: NetProfile,
    ) -> NetYielding<Self::Vocab, NetConnect, Handle>
    where
        Self::Vocab: Yields<NetConnect>;

    /// Opens a stream to `endpoint` itself, with the TLS settings of
    /// `profile`.
    fn open(
        self,
        endpoint: NetEndpoint,
        profile: NetProfile,
    ) -> NetYielding<Self::Vocab, NetOpen, Handle>
    where
        Self::Vocab: Yields<NetOpen>;

    /// Upgrades an open stream to TLS, verifying the certificate against
    /// `host` and offering `alpn`.
    ///
    /// Refused with [`TlsUpgradeUnread`] while the stream holds unread
    /// bytes.
    fn tls_upgrade(
        self,
        handle: Handle,
        host: String,
        alpn: Vec<String>,
    ) -> impl Future<Output = Result<(), NetError>>
    where
        Self::Vocab: Yields<NetTlsUpgrade>;

    /// Accepts TLS on an open stream as its server, accepting `alpn`.
    ///
    /// Commands a client pipelined past STARTTLS came in plaintext: they are
    /// refused here with [`TlsUpgradeUnread`], never read as if they came
    /// over TLS.
    fn tls_accept(
        self,
        handle: Handle,
        alpn: Vec<String>,
    ) -> impl Future<Output = Result<(), NetError>>
    where
        Self::Vocab: Yields<NetTlsAccept>;

    /// Binds a datagram socket on `local`; gives its handle and the address
    /// bound.
    fn bind(self, local: SocketAddr) -> NetYielding<Self::Vocab, NetBind, NetBindData>
    where
        Self::Vocab: Yields<NetBind>;

    /// Sends `datagram` to `peer` as it is; the host hands the emptied
    /// buffer back, for the next datagram.
    fn send_to(
        self,
        handle: Handle,
        peer: SocketAddr,
        datagram: Vec<u8>,
    ) -> NetYielding<Self::Vocab, NetSendTo, Vec<u8>>
    where
        Self::Vocab: Yields<NetSendTo>;

    /// Waits for the first of a datagram or bytes on the watched handles,
    /// the deadline, or a notification; `then` sees the wake.
    ///
    /// A watched stream already holding unread bytes ends it at once, unseen
    /// by the host, so a peer with nothing more to send is never waited on.
    fn wait<F, T>(self, wait: NetWaitFor, then: F) -> impl Future<Output = Result<T, NetError>>
    where
        Self::Vocab: Yields<NetWait>,
        F: for<'r> FnOnce(NetWake<'r>) -> T;
}

impl<V: Vocab> NetAsk for Io<V> {
    type Vocab = V;

    fn read<F, T>(self, handle: Handle, then: F) -> impl Future<Output = Result<T, NetError>>
    where
        V: Yields<NetRead>,
        F: for<'r> FnOnce(ReadView<'r>) -> T,
    {
        read_ask::<V, F, T>(handle, None, then)
    }

    fn read_timeout<F, T>(
        self,
        handle: Handle,
        timeout: Duration,
        then: F,
    ) -> impl Future<Output = Result<T, NetError>>
    where
        V: Yields<NetRead>,
        F: for<'r> FnOnce(ReadView<'r>) -> T,
    {
        read_ask::<V, F, T>(handle, Some(timeout), then)
    }

    async fn read_until<F, T>(self, handle: Handle, mut then: F) -> Result<T, NetError>
    where
        V: Yields<NetRead>,
        F: for<'r> FnMut(ReadView<'r>) -> Option<T>,
    {
        let mut done = |view: ReadView<'_>| {
            let eof = view.eof();

            match then(view) {
                Some(done) => Some(Ok(done)),
                None if eof => Some(Err(NetError::Eof)),
                None => None,
            }
        };

        if let Some(done) = PeekOrRead::<V, NetRead, _>::new(handle, &mut done).await? {
            return done;
        }

        loop {
            if let Some(done) = self.read(handle, &mut done).await? {
                return done;
            }
        }
    }

    async fn write(self, handle: Handle, pieces: &[&[u8]]) -> Result<(), NetError>
    where
        V: Yields<NetWrite>,
    {
        let mut left: usize = pieces.iter().map(|piece| piece.len()).sum();
        let mut chunk = Vec::with_capacity(left.min(NET_WRITE_CHUNK));

        for piece in pieces {
            let mut piece = *piece;

            while !piece.is_empty() {
                let room = NET_WRITE_CHUNK - chunk.len();
                let (now, rest) = piece.split_at(room.min(piece.len()));
                chunk.extend_from_slice(now);
                piece = rest;

                if chunk.len() == NET_WRITE_CHUNK {
                    let full = mem::take(&mut chunk);
                    write_chunk::<V>(handle, full).await?;
                    left -= NET_WRITE_CHUNK;
                    chunk.reserve_exact(left.min(NET_WRITE_CHUNK));
                }
            }
        }

        if !chunk.is_empty() {
            write_chunk::<V>(handle, chunk).await?;
        }

        Ok(())
    }

    async fn write_owned(self, handle: Handle, bytes: Vec<u8>) -> Result<(), NetError>
    where
        V: Yields<NetWrite>,
    {
        if bytes.len() > NET_WRITE_CHUNK {
            return self.write(handle, &[&bytes]).await;
        }

        if bytes.is_empty() {
            return Ok(());
        }

        write_chunk::<V>(handle, bytes).await
    }

    fn close(self, handle: Handle) -> NetYielding<V, NetClose, ()>
    where
        V: Yields<NetClose>,
    {
        Yielding::new(handle, |reply| reply)
    }

    fn connect(
        self,
        endpoint: NetEndpoint,
        profile: NetProfile,
    ) -> NetYielding<V, NetConnect, Handle>
    where
        V: Yields<NetConnect>,
    {
        Yielding::new(NetConnectTo { endpoint, profile }, |reply| reply)
    }

    fn open(self, endpoint: NetEndpoint, profile: NetProfile) -> NetYielding<V, NetOpen, Handle>
    where
        V: Yields<NetOpen>,
    {
        Yielding::new(NetConnectTo { endpoint, profile }, |reply| reply)
    }

    async fn tls_upgrade(
        self,
        handle: Handle,
        host: String,
        alpn: Vec<String>,
    ) -> Result<(), NetError>
    where
        V: Yields<NetTlsUpgrade>,
    {
        plaintext_refuse(self, handle).await?;

        let ask = NetTlsUpgradeParams { handle, host, alpn };
        self.r#yield::<NetTlsUpgrade, _, _>(ask, |reply| reply)
            .await
    }

    async fn tls_accept(self, handle: Handle, alpn: Vec<String>) -> Result<(), NetError>
    where
        V: Yields<NetTlsAccept>,
    {
        plaintext_refuse(self, handle).await?;

        let ask = NetTlsAcceptParams { handle, alpn };
        self.r#yield::<NetTlsAccept, _, _>(ask, |reply| reply).await
    }

    fn bind(self, local: SocketAddr) -> NetYielding<V, NetBind, NetBindData>
    where
        V: Yields<NetBind>,
    {
        Yielding::new(local, |reply| reply)
    }

    fn send_to(
        self,
        handle: Handle,
        peer: SocketAddr,
        datagram: Vec<u8>,
    ) -> NetYielding<V, NetSendTo, Vec<u8>>
    where
        V: Yields<NetSendTo>,
    {
        let ask = NetSendToParams {
            handle,
            peer,
            datagram,
        };

        Yielding::new(ask, |reply| reply)
    }

    fn wait<F, T>(self, wait: NetWaitFor, then: F) -> impl Future<Output = Result<T, NetError>>
    where
        V: Yields<NetWait>,
        F: for<'r> FnOnce(NetWake<'r>) -> T,
    {
        let then = move |reply: Result<NetWake<'_>, NetError>| reply.map(then);
        Yielding::<V, NetWait, _>::new(wait, then)
    }
}

/// Asks a read, with or without a timeout.
fn read_ask<V, F, T>(
    handle: Handle,
    timeout: Option<Duration>,
    then: F,
) -> impl Future<Output = Result<T, NetError>>
where
    V: Yields<NetRead>,
    F: for<'r> FnOnce(ReadView<'r>) -> T,
{
    let then = move |reply: Result<ReadView<'_>, NetError>| reply.map(then);
    Yielding::<V, NetRead, _>::new(NetReadParams { handle, timeout }, then)
}

/// Asks one chunk of a write.
///
/// One request type for every chunk, so a vocabulary compiles one future
/// for them all instead of one per call site.
fn write_chunk<V>(handle: Handle, chunk: Vec<u8>) -> NetYielding<V, NetWrite, ()>
where
    V: Yields<NetWrite>,
{
    let ask = NetWriteParams {
        handle,
        bytes: chunk,
    };

    Yielding::new(ask, |reply| reply)
}

/// Refuses a TLS handshake while the stream holds unread bytes.
async fn plaintext_refuse<V: Vocab>(io: Io<V>, handle: Handle) -> Result<(), NetError> {
    let unread = io.peek(handle, |view| view.data().len()).await;

    match unread {
        0 => Ok(()),
        unread => Err(NetError::failed(TlsUpgradeUnread(unread))),
    }
}

/// The network answers of a host, beside [`Answer`]'s own.
///
/// Implemented for every `Answer`: a host reads into
/// [`Answer::spare`] then records the bytes with one of these.
pub trait NetAnswer {
    /// The vocabulary of the request answered.
    type Vocab: Vocab;

    /// Records `n` bytes read from `handle` into [`Answer::spare`], zero
    /// meaning the end of the stream: the answer to its read.
    fn filled(self, handle: Handle, n: usize)
    where
        Self::Vocab: Yields<NetRead>;

    /// Records a datagram of `n` bytes from `from`, received into
    /// [`Answer::spare`], at `now` on the host's clock: the answer to a
    /// wait.
    ///
    /// The coroutine sees it whole and alone: what it leaves is dropped.
    fn received(self, handle: Handle, from: SocketAddr, n: usize, now: Duration)
    where
        Self::Vocab: Yields<NetWait>;

    /// Records `n` bytes read from the stream `handle` into
    /// [`Answer::spare`], zero meaning its end, at `now` on the host's
    /// clock: the answer to a wait.
    fn streamed(self, handle: Handle, n: usize, now: Duration)
    where
        Self::Vocab: Yields<NetWait>;

    /// Answers a wait with the bytes `handle`'s buffer already recorded, a
    /// datagram from `from` or a stream's bytes, for a forwarded wait.
    fn woken(self, handle: Handle, from: Option<SocketAddr>, now: Option<Duration>)
    where
        Self::Vocab: Yields<NetWait>;
}

impl<V: Vocab, B: HostBuffers> NetAnswer for Answer<'_, V, B> {
    type Vocab = V;

    fn filled(mut self, handle: Handle, n: usize)
    where
        V: Yields<NetRead>,
    {
        self.buffers().filled(handle, n);
        self.lend::<NetRead>(handle);
    }

    fn received(mut self, handle: Handle, from: SocketAddr, n: usize, now: Duration)
    where
        V: Yields<NetWait>,
    {
        self.buffers().filled(handle, n);
        self.woken(handle, Some(from), Some(now));
    }

    fn streamed(mut self, handle: Handle, n: usize, now: Duration)
    where
        V: Yields<NetWait>,
    {
        self.buffers().filled(handle, n);
        self.woken(handle, None, Some(now));
    }

    fn woken(self, handle: Handle, from: Option<SocketAddr>, now: Option<Duration>)
    where
        V: Yields<NetWait>,
    {
        let viewed = Viewed { handle, from, now };
        self.viewed(viewed, wake_reply::<V>);
    }
}

#[cfg(test)]
mod tests {
    use core::{error::Error, pin::pin};

    use alloc::{string::ToString, vec::Vec};

    use io_free::{
        buffer::{Handle, ReadBuffer},
        io::Io,
        pump::{Pump, PumpState, Refused},
        slot::Route,
        vocab,
        vocab::{Request, Yields},
    };

    use crate::{
        NetAsk, NetClose, NetError, NetOutOfStep, NetOutput, NetRead, NetSlot, NetTooManyStreams,
        NetWrite, NetYield,
        connect::{NetConnect, NetEndpoint, NetOpen, NetProfile},
        datagram::{NetBind, NetSendTo},
        tls::{NetTlsAccept, NetTlsUpgrade},
        wait::NetWait,
    };

    /// A request answered by a count, a request of this test alone.
    pub enum Count {}

    impl Request for Count {
        type Params = ();
        type Output<'a> = u32;
    }

    vocab! {
        Grouped, GroupedYield, GroupedOutput {
            Net(group net_group),
            Count(Count),
        }
    }

    /// The source of a failure, as the type `T` it holds.
    fn source<T: Error + 'static>(err: &NetError) -> Option<&T> {
        err.source().and_then(|source| source.downcast_ref())
    }

    /// Holds when `Q` goes to the net slot.
    fn routes_to_the_net_slot<Q: Route<Slot = NetSlot>>() {}

    #[test]
    fn a_timeout_and_an_end_of_stream_display_without_source() {
        let timed_out = NetError::TimedOut;
        assert_eq!(timed_out.to_string(), "Network request timed out");
        assert!(timed_out.source().is_none());

        let eof = NetError::Eof;
        assert_eq!(eof.to_string(), "Stream ended before the read completed");
        assert!(eof.source().is_none());
    }

    /// A read or a write refused because a run before was dropped
    /// mid-command fails as the host's own error, `NetOutOfStep`, so a
    /// session reads it as a lost connection.
    #[test]
    fn a_stream_request_refused_out_of_step_fails_as_a_lost_connection() {
        let Some(Err(read)) = NetRead::refuse(Refused::OutOfStep) else {
            panic!("a read is refused");
        };
        let write = NetWrite::refuse(Refused::OutOfStep).unwrap().unwrap_err();

        for err in [read, write] {
            assert!(matches!(err, NetError::Failed(_)));
            assert_eq!(source::<NetOutOfStep>(&err), Some(&NetOutOfStep));
            assert_eq!(
                err.source().unwrap().to_string(),
                "Stream out of step after a run dropped mid-command"
            );
        }
    }

    /// A stream request refused because its run touches too many open
    /// streams fails with `NetTooManyStreams` as its source.
    #[test]
    fn a_stream_request_refused_for_too_many_streams_names_it() {
        let err = NetError::from(Refused::TooManyStreams);

        assert!(matches!(err, NetError::Failed(_)));
        assert_eq!(source::<NetTooManyStreams>(&err), Some(&NetTooManyStreams));
        assert_eq!(
            err.source().unwrap().to_string(),
            "Too many open streams in one run"
        );
    }

    /// Every network request, datagram ones included, goes to the one net
    /// slot, so one module owns every stream and socket.
    #[test]
    fn every_network_request_routes_to_the_net_slot() {
        routes_to_the_net_slot::<NetRead>();
        routes_to_the_net_slot::<NetWrite>();
        routes_to_the_net_slot::<NetConnect>();
        routes_to_the_net_slot::<NetOpen>();
        routes_to_the_net_slot::<NetTlsUpgrade>();
        routes_to_the_net_slot::<NetTlsAccept>();
        routes_to_the_net_slot::<NetClose>();
        routes_to_the_net_slot::<NetBind>();
        routes_to_the_net_slot::<NetSendTo>();
        routes_to_the_net_slot::<NetWait>();
    }

    /// Connects, closes, then counts.
    async fn connect_close_count<V>(io: Io<V>) -> u32
    where
        V: Yields<NetConnect> + Yields<NetClose> + Yields<Count>,
    {
        let handle = io
            .connect(NetEndpoint::Unix("sock".into()), NetProfile::default())
            .await
            .unwrap();
        io.close(handle).await.unwrap();
        io.r#yield::<Count, _, _>((), |count| count).await
    }

    #[test]
    fn a_group_travels_in_one_variant() {
        let coroutine = pin!(connect_close_count(Io::<Grouped>::new()));
        let mut pump = Pump::<Grouped, _, _>::new(coroutine, ReadBuffer::new(4, 4));
        let mut asked = Vec::new();

        let output = loop {
            match pump.resume() {
                PumpState::Yielded {
                    request: ask,
                    answer,
                } => match ask {
                    GroupedYield::Net(NetYield::Connect(_)) => {
                        asked.push("connect");
                        answer.reply(GroupedOutput::Net(NetOutput::Connect(Ok(Handle(1)))));
                    }
                    GroupedYield::Net(NetYield::Close(_)) => {
                        asked.push("close");
                        answer.reply(<Grouped as Yields<NetClose>>::reply(Ok(())));
                    }
                    GroupedYield::Net(_) => panic!("unexpected network request"),
                    GroupedYield::Count(()) => {
                        asked.push("count");
                        answer.reply(GroupedOutput::Count(3));
                    }
                },
                PumpState::Complete(output) => break output,
            }
        };

        assert_eq!(output, 3);
        assert_eq!(asked, ["connect", "close", "count"]);
    }

    /// `take` reaches into the group's variant, and gives the sum back
    /// whole for any other request.
    #[test]
    fn take_picks_a_request_through_the_group() {
        let count = <Grouped as Yields<Count>>::wrap(());
        let count = <Grouped as Yields<NetClose>>::take(count).expect_err("a count");
        assert!(<Grouped as Yields<Count>>::take(count).is_ok());

        let close = <Grouped as Yields<NetClose>>::wrap(Handle(4));
        let close = <Grouped as Yields<NetRead>>::take(close).expect_err("a close");
        let close = <Grouped as Yields<Count>>::take(close).expect_err("a close");
        assert_eq!(
            <Grouped as Yields<NetClose>>::take(close).ok(),
            Some(Handle(4))
        );
    }

    /// A group request answered with the reply of another variant.
    #[test]
    #[should_panic(expected = "reply of another kind")]
    fn a_group_request_answered_with_another_variant() {
        let coroutine = pin!(Io::<Grouped>::new().read(Handle(0), |_| ()));
        let mut pump = Pump::<Grouped, _, _>::new(coroutine, ReadBuffer::new(4, 4));
        let PumpState::Yielded { request: _, answer } = pump.resume() else {
            panic!("a read");
        };
        answer.reply(GroupedOutput::Count(0));
        pump.resume();
    }
}
