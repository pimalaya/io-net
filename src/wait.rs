//! # Wait requests
//!
//! The one request a push protocol loops on: the first of a datagram or a
//! stream's bytes on any of its handles, a deadline, or a notification.
//!
//! A wait is asked again after each wake, with its earliest deadline: the
//! coroutine keeps its timers as values, so nothing stays in flight to
//! cancel.

use core::{net::SocketAddr, time::Duration};

use io_free::{
    buffer::{Handle, ReadView},
    pump::{Refused, Viewed},
    vocab::{Request, Yields},
};

use crate::{NetError, datagram::NetFilter};

/// The most handles one wait watches.
///
/// Every request of a vocabulary holding the wait, any embedding the
/// [`Net`](crate::Net) group, is as large as it, so it stays small.
/// More handles take several waits in a layer, or one socket shared through
/// [`NetFilter`]s.
pub const NET_WAIT_HANDLES: usize = 4;

/// The handles a wait watches, held inline: a wait allocates nothing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NetHandles {
    len: u8,
    handles: [Handle; NET_WAIT_HANDLES],
}

impl NetHandles {
    /// No handle: a wait for the deadline or a notification only.
    pub const fn none() -> Self {
        Self {
            len: 0,
            handles: [Handle(0); NET_WAIT_HANDLES],
        }
    }

    /// One handle.
    pub const fn one(handle: Handle) -> Self {
        let mut handles = Self::none();
        handles.handles[0] = handle;
        handles.len = 1;
        handles
    }

    /// Adds `handle` unless already there; panics past
    /// [`NET_WAIT_HANDLES`].
    pub fn push(&mut self, handle: Handle) {
        if self.contains(handle) {
            return;
        }

        assert!(self.len() < NET_WAIT_HANDLES, "too many handles in a wait");
        self.handles[self.len()] = handle;
        self.len += 1;
    }

    /// Whether `handle` is watched.
    pub fn contains(&self, handle: Handle) -> bool {
        self.as_slice().contains(&handle)
    }

    /// How many handles are watched.
    pub fn len(&self) -> usize {
        self.len as usize
    }

    /// Whether no handle is watched.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The watched handles, in the order they were added.
    pub fn as_slice(&self) -> &[Handle] {
        &self.handles[..self.len()]
    }
}

impl Default for NetHandles {
    fn default() -> Self {
        Self::none()
    }
}

/// What a wait watches.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct NetWaitFor {
    /// The handles whose datagrams or bytes end the wait.
    pub handles: NetHandles,
    /// When the wait ends with nothing, on the host's clock
    /// (io-time's `TimeNow`); `None` waits for ever.
    pub deadline: Option<Duration>,
    /// The datagrams this wait takes.
    pub filter: NetFilter,
}

impl NetWaitFor {
    /// A wait on one handle for any datagram, until `deadline`.
    pub fn one(handle: Handle, deadline: Option<Duration>) -> Self {
        Self {
            handles: NetHandles::one(handle),
            deadline,
            filter: NetFilter::ANY,
        }
    }
}

/// What ended a wait.
pub enum NetWoken<'a> {
    /// One datagram came on `handle` from `from`, whole in `view`: what the
    /// closure leaves unconsumed is dropped with it.
    Datagram {
        /// The socket it came on.
        handle: Handle,
        /// The peer that sent it.
        from: SocketAddr,
        /// The datagram.
        view: ReadView<'a>,
    },
    /// Bytes came on the stream `handle`, every unread one in `view`.
    ///
    /// What the closure leaves stays unread. An empty view at
    /// [`ReadView::eof`] is the stream's end.
    Bytes {
        /// The stream they came on.
        handle: Handle,
        /// The unread bytes.
        view: ReadView<'a>,
    },
    /// The deadline passed.
    Deadline,
    /// The application has something for the coroutine, to ask with a
    /// request of its own: not an interruption, the coroutine goes on.
    Notified,
}

/// A wake, and the host's clock when it happened.
pub struct NetWake<'a> {
    /// The host's clock at the wake, so a coroutine keeping timers needs no
    /// clock request.
    ///
    /// `None` only when the pump answered from a stream's unread bytes: the
    /// host was not asked, so the coroutine's last reading stands.
    pub now: Option<Duration>,
    /// What ended the wait.
    pub woken: NetWoken<'a>,
}

/// Waits for the first of a datagram or bytes on any watched handle, the
/// deadline, or a notification.
///
/// The pump answers it itself, unseen by the host, when a watched stream
/// already holds unread bytes.
pub enum NetWait {}

impl Request for NetWait {
    type Params = NetWaitFor;
    type Output<'a> = Result<NetWake<'a>, NetError>;

    fn unread_handles(wait: &NetWaitFor) -> &[Handle] {
        wait.handles.as_slice()
    }

    fn wake<'a>(handle: Handle, view: ReadView<'a>) -> Self::Output<'a> {
        Ok(NetWake {
            now: None,
            woken: NetWoken::Bytes { handle, view },
        })
    }

    fn handles(ask: &NetWaitFor) -> &[Handle] {
        ask.handles.as_slice()
    }

    fn refuse<'a>(why: Refused) -> Option<Self::Output<'a>> {
        Some(Err(why.into()))
    }
}

/// Puts the wake the host recorded in the vocabulary's output sum.
pub(crate) fn wake_reply<'b, V: Yields<NetWait>>(
    viewed: Viewed,
    view: ReadView<'b>,
) -> V::Output<'b> {
    let handle = viewed.handle;

    let woken = match viewed.from {
        Some(from) => NetWoken::Datagram { handle, from, view },
        None => NetWoken::Bytes { handle, view },
    };

    V::reply(Ok(NetWake {
        now: viewed.now,
        woken,
    }))
}

#[cfg(test)]
mod tests {
    use core::error::Error;

    use io_free::{buffer::Handle, pump::Refused, vocab::Request};

    use crate::{
        NetError, NetOutOfStep,
        wait::{NET_WAIT_HANDLES, NetHandles, NetWait, NetWaitFor},
    };

    #[test]
    #[should_panic = "too many handles in a wait"]
    fn handles_past_the_limit_panic() {
        let mut handles = NetHandles::none();

        for n in 0..=NET_WAIT_HANDLES as u32 {
            handles.push(Handle(n));
        }
    }

    /// A wait touches every handle it watches, so a run dropped mid-wait
    /// marks them all, and a refused wait fails as a lost connection.
    #[test]
    fn a_wait_touches_every_watched_handle() {
        let mut handles = NetHandles::none();
        handles.push(Handle(1));
        handles.push(Handle(2));

        let wait = NetWaitFor {
            handles,
            ..Default::default()
        };

        assert_eq!(NetWait::handles(&wait), [Handle(1), Handle(2)]);
        assert_eq!(NetWait::unread_handles(&wait), [Handle(1), Handle(2)]);

        let Some(Err(err)) = NetWait::refuse(Refused::OutOfStep) else {
            panic!("a wait is refused");
        };
        assert!(matches!(err, NetError::Failed(_)));
        let source = err.source().and_then(|source| source.downcast_ref());
        assert_eq!(source, Some(&NetOutOfStep));
    }
}
