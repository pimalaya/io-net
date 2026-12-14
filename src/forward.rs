//! # Forward
//!
//! Passing network requests one level down, for layers: reads and waits
//! move the bytes below into the layer's own buffer, TLS handshakes refuse
//! while bytes wait unread below, the rest goes down and up as is.

use core::{future::Future, net::SocketAddr, time::Duration};

use io_free::{
    buffer::{Handle, HostBuffers, ReadBufferFull, ReadView},
    forward::{Forward, copy, owned},
    io::Io,
    pump::Answer,
    vocab::Yields,
};

use crate::{
    NetAnswer, NetAsk, NetClose, NetError, NetRead, NetWrite,
    connect::{NetConnect, NetOpen},
    datagram::{NetBind, NetSendTo},
    tls::{NetTlsAccept, NetTlsUpgrade},
    wait::{NetWait, NetWake, NetWoken},
};

/// Moves the bytes below into the layer's own buffer, those already unread
/// first, without a read.
///
/// As many as the layer's buffer grows to hold, the rest waiting below; full,
/// the inner read gets [`NetError::BufferFull`]. The bytes leave the buffer
/// below for good, so the layer's lives as long as the stream.
impl Forward for NetRead {
    async fn forward<V, W, B>(io: Io<V>, ask: Self::Params, mut answer: Answer<'_, W, B>)
    where
        V: Yields<Self>,
        W: Yields<Self>,
        B: HostBuffers,
    {
        let handle = ask.handle;

        let unread = io.peek(handle, |mut view| {
            match view.data().is_empty() && !view.eof() {
                true => None,
                false => Some(copy(&mut view, handle, &mut answer)),
            }
        });

        let copied = match unread.await {
            Some(copied) => copied,
            None => {
                let then = |reply: Result<ReadView<'_>, NetError>| {
                    reply.map(|mut view| copy(&mut view, handle, &mut answer))
                };

                match io.r#yield::<NetRead, _, _>(ask, then).await {
                    Ok(copied) => copied,
                    Err(err) => return answer.fail::<NetRead>(err),
                }
            }
        };

        match copied {
            Ok(()) => answer.lend::<NetRead>(handle),
            Err(full) => answer.fail::<NetRead>(full.into()),
        }
    }
}

/// Upgrades below through [`NetAsk::tls_upgrade`], as asked.
///
/// Refused while bytes wait unread below, which the coroutine asking it
/// never saw: it sees the layer's buffer only.
impl Forward for NetTlsUpgrade {
    async fn forward<V, W, B>(io: Io<V>, ask: Self::Params, answer: Answer<'_, W, B>)
    where
        V: Yields<Self>,
        W: Yields<Self>,
        B: HostBuffers,
    {
        let reply = io.tls_upgrade(ask.handle, ask.host, ask.alpn).await;
        answer.reply(W::reply(reply));
    }
}

/// Accepts below through [`NetAsk::tls_accept`], as asked, refused as a
/// forwarded upgrade.
impl Forward for NetTlsAccept {
    async fn forward<V, W, B>(io: Io<V>, ask: Self::Params, answer: Answer<'_, W, B>)
    where
        V: Yields<Self>,
        W: Yields<Self>,
        B: HostBuffers,
    {
        let reply = io.tls_accept(ask.handle, ask.alpn).await;
        answer.reply(W::reply(reply));
    }
}

/// Requests whose reply owns its data: it goes up as is.
///
/// A close needs nothing more: the layer's pump forgot the stream's buffer
/// as it handed the close out.
macro_rules! forward_owned {
    ($($q:ty),* $(,)?) => {
        $(
            impl Forward for $q {
                fn forward<V, W, B>(
                    io: Io<V>,
                    ask: Self::Params,
                    answer: Answer<'_, W, B>,
                ) -> impl Future<Output = ()>
                where
                    V: Yields<Self>,
                    W: Yields<Self>,
                    B: HostBuffers,
                {
                    owned::<Self, _, _, _, _>(io, ask, answer)
                }
            }
        )*
    };
}

forward_owned!(NetWrite, NetConnect, NetOpen, NetClose, NetBind, NetSendTo);

/// Waits below, bytes unread there ending it at once, unseen by the host.
///
/// A stream's bytes move up as for a read. A datagram moves whole, or is
/// dropped and the inner wait failed with [`NetError::BufferFull`]. A
/// deadline or a notification goes up as is.
impl Forward for NetWait {
    async fn forward<V, W, B>(io: Io<V>, ask: Self::Params, mut answer: Answer<'_, W, B>)
    where
        V: Yields<Self>,
        W: Yields<Self>,
        B: HostBuffers,
    {
        let then = |wake: NetWake<'_>| {
            let now = wake.now;

            match wake.woken {
                NetWoken::Datagram {
                    handle,
                    from,
                    mut view,
                } => {
                    let copied = copy(&mut view, handle, &mut answer).and_then(|()| {
                        match view.data().is_empty() {
                            true => Ok(()),
                            false => {
                                let held = answer.buffers().view(handle).data().len();
                                Err(ReadBufferFull(held))
                            }
                        }
                    });

                    Woke::Bytes(handle, Some(from), now, copied)
                }
                NetWoken::Bytes { handle, mut view } => {
                    let copied = copy(&mut view, handle, &mut answer);
                    Woke::Bytes(handle, None, now, copied)
                }
                NetWoken::Deadline => Woke::Owned(NetWake {
                    now,
                    woken: NetWoken::Deadline,
                }),
                NetWoken::Notified => Woke::Owned(NetWake {
                    now,
                    woken: NetWoken::Notified,
                }),
            }
        };

        match io.wait(ask, then).await {
            Err(err) => answer.fail::<NetWait>(err),
            Ok(Woke::Owned(wake)) => answer.reply(W::reply(Ok(wake))),
            Ok(Woke::Bytes(handle, from, now, Ok(()))) => answer.woken(handle, from, now),
            Ok(Woke::Bytes(handle, from, _, Err(full))) => {
                if from.is_some() {
                    answer.buffers().drain(handle);
                }

                answer.fail::<NetWait>(full.into())
            }
        }
    }
}

/// What a forwarded wait brought up.
enum Woke {
    /// Bytes moved into the layer's buffer: the handle, the peer of a
    /// datagram, the host's clock and whether they all fit.
    Bytes(
        Handle,
        Option<SocketAddr>,
        Option<Duration>,
        Result<(), ReadBufferFull>,
    ),
    /// A wake holding no bytes.
    Owned(NetWake<'static>),
}

#[cfg(test)]
mod tests {
    use core::{future::Future, pin::Pin, pin::pin};

    use alloc::{string::String, vec, vec::Vec};

    use io_free::{
        buffer::{Handle, HostBuffers, ReadBuffer},
        forward::Relay,
        io::Io,
        pump::{Pump, PumpState},
        vocab,
        vocab::Vocab,
    };

    use crate::{NetAsk, NetError, NetRead, NetWrite, tls::NetTlsUpgrade};

    const H: Handle = Handle(0);

    vocab! {
        Lay, LayYield, LayOutput {
            Read(NetRead),
            Write(NetWrite),
            TlsUpgrade(NetTlsUpgrade),
        }
    }

    vocab! {
        Lines, LinesYield, LinesOutput {
            Read(NetRead),
            Write(NetWrite),
        }
    }

    /// A layer passing every request of `inner`, a coroutine over `W`
    /// pinned by the caller, down to `V`, over `buffer`.
    async fn relay_any<W, V, F, B>(_: Io<W>, io: Io<V>, inner: Pin<&mut F>, buffer: B) -> F::Output
    where
        W: Relay<V>,
        V: Vocab,
        F: Future,
        B: HostBuffers,
    {
        let mut pump = Pump::<W, _, _>::new(inner, buffer);

        loop {
            match pump.resume() {
                PumpState::Yielded {
                    request: ask,
                    answer,
                } => {
                    W::forward(ask, io, answer).await;
                }
                PumpState::Complete(output) => break output,
            }
        }
    }

    /// Reads a line, upgrades to TLS, reads what came.
    async fn line_then_upgrade(io: Io<Lay>) -> Result<Vec<u8>, NetError> {
        io.read_until(H, |mut view| {
            let end = view.data().iter().position(|byte| *byte == b'\n')?;
            view.consume(end + 1);
            Some(())
        })
        .await?;
        let alpn = vec![String::from("smtp")];
        io.tls_upgrade(H, String::from("smtp.example.org"), alpn)
            .await?;
        io.read(H, |view| view.data().to_vec()).await
    }

    /// Holds when `T` is `Send`.
    fn send<T: Send>(_: &T) {}

    /// One generic relay runs a coroutine over a vocabulary of its own
    /// above a larger one, and over the same one.
    #[test]
    fn a_relay_is_written_once_for_any_vocabulary() {
        let lines = Io::<Lines>::new();
        let lay = Io::<Lay>::new();

        let narrow = pin!(async { lines.write(H, &[b"EHLO\n"]).await });
        let narrow = relay_any(lines, lay, narrow, ReadBuffer::new(4, 64));
        send(&narrow);

        let same = pin!(line_then_upgrade(lay));
        let same = relay_any(lay, lay, same, ReadBuffer::new(4, 64));
        send(&same);
    }

    /// Layers keep a coroutine `Send`, so a multi-thread runtime can move
    /// it.
    #[test]
    fn a_coroutine_through_layers_stays_send() {
        let io = Io::<Lay>::new();
        let inner = pin!(line_then_upgrade(io));
        let one = pin!(relay_any(io, io, inner, ReadBuffer::new(4, 4)));
        let deep = relay_any(io, io, one, ReadBuffer::new(4, 4));
        send(&deep);
    }
}
