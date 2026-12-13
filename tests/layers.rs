//! # Stacked layers
//!
//! Layers stacked several deep against a peer that sends what it has once,
//! then waits, as a socket does.
//!
//! What crosses them besides plain reads and upgrades (tests/nesting.rs): a
//! peek between two replies, failures, interruptions, closes, and a layer
//! answering reads and writes itself (a cipher) between plain relays.
//!
//! The peer answers a read past its last byte with
//! [`NetError::Interrupted`] and counts it as a stall: on a real stream
//! that read blocks forever. A host handing every read some bytes hides
//! a layer waiting on a silent peer.

use std::{
    error::Error,
    future::Future,
    io, mem,
    pin::{Pin, pin},
    time::Duration,
};

use io_free::{
    buffer::{Handle, HostBuffers, ReadBuffer, ReadBufferFull, ReadView},
    forward::{Forward, owned},
    io::Io,
    pump::{Answer, Pump, PumpState},
    vocab,
    vocab::{Request, Yields},
};
use io_net::{NetAnswer, NetAsk, NetClose, NetError, NetRead, NetWrite, tls::*};

/// A sleep the host interrupted, a request of this test alone.
#[derive(Clone, Copy, Debug)]
pub struct Interrupted;

/// Sleeps, a request of this test alone.
pub enum Sleep {}

impl Request for Sleep {
    type Params = Duration;
    type Output<'a> = Result<(), Interrupted>;
}

/// Asked again one level down, its reply going up as is.
impl Forward for Sleep {
    fn forward<V, W, B>(
        io: Io<V>,
        ask: Duration,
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

vocab! {
    Lay, LayYield, LayOutput {
        Read(NetRead),
        Write(NetWrite),
        Close(NetClose),
        TlsUpgrade(NetTlsUpgrade),
        Sleep(Sleep),
    }
}

const IO: Io<Lay> = Io::new();
const H: Handle = Handle(0);

/// A layer passing every request of `inner`, pinned by the caller, down,
/// over `buffer`.
async fn relay<F: Future, B: HostBuffers>(inner: Pin<&mut F>, buffer: B) -> F::Output {
    let mut pump = Pump::<Lay, _, _>::new(inner, buffer);

    loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                answer,
            } => {
                ask.forward(IO, answer).await;
            }
            PumpState::Complete(output) => break output,
        }
    }
}

/// A layer ciphering what `inner` writes and deciphering what it reads
/// with `key`, passing the rest down, `inner` pinned by the caller.
///
/// A read takes the bytes already unread below first, without a read.
async fn xor<F: Future>(inner: Pin<&mut F>, key: u8) -> F::Output {
    let mut pump = Pump::<Lay, _, _>::new(inner, ReadBuffer::new(4, 64));

    loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                mut answer,
            } => match ask {
                LayYield::Write(params) => {
                    let bytes: Vec<u8> = params.bytes.iter().map(|byte| byte ^ key).collect();
                    let written = IO.write(params.handle, &[&bytes]).await;
                    answer.reply(LayOutput::Write(written));
                }
                LayYield::Read(params) => {
                    let decipher = |mut view: ReadView<'_>| {
                        let data = view.data();
                        let spare = answer.spare(params.handle)?;
                        let n = data.len().min(spare.len());

                        for (to, from) in spare.iter_mut().zip(&data[..n]) {
                            *to = from ^ key;
                        }

                        view.consume(n);
                        Ok::<_, ReadBufferFull>(n)
                    };

                    let unread = IO.peek(params.handle, |view| !view.data().is_empty()).await;

                    let n = match unread {
                        true => Ok(IO.peek(params.handle, decipher).await),
                        false => {
                            let then = |reply: Result<ReadView<'_>, NetError>| reply.map(decipher);
                            IO.r#yield::<NetRead, _, _>(params, then).await
                        }
                    };

                    match n {
                        Ok(Ok(n)) => answer.filled(params.handle, n),
                        Ok(Err(full)) => answer.fail::<NetRead>(full.into()),
                        Err(err) => answer.fail::<NetRead>(err),
                    }
                }
                ask => ask.forward(IO, answer).await,
            },
            PumpState::Complete(output) => break output,
        }
    }
}

/// What a peer did with a coroutine.
#[derive(Debug, Default)]
struct Peer {
    /// Every request kind asked, in order.
    asked: Vec<&'static str>,
    /// Reads asked once the peer had nothing left to send.
    stalled: usize,
    /// Every byte written to the peer.
    written: Vec<u8>,
}

/// A peer sending `incoming` in reads of at most `chunk` bytes, then
/// nothing. `fault` answers the request of that index with that error.
fn peer<F: Future>(
    coroutine: F,
    incoming: &[u8],
    chunk: usize,
    fault: Option<(usize, NetError)>,
) -> (F::Output, Peer) {
    let coroutine = pin!(coroutine);
    let mut pump = Pump::<Lay, _, _>::new(coroutine, ReadBuffer::new(4096, 4096));
    let mut incoming = incoming.to_vec();
    let mut peer = Peer::default();

    let output = loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                mut answer,
            } => {
                let fault = match &fault {
                    Some((at, err)) if *at == peer.asked.len() => Some(err.clone()),
                    _ => None,
                };

                match ask {
                    LayYield::Read(params) => {
                        peer.asked.push("read");

                        if let Some(err) = fault {
                            answer.fail::<NetRead>(err);
                        } else if incoming.is_empty() {
                            peer.stalled += 1;
                            answer.fail::<NetRead>(NetError::Interrupted);
                        } else {
                            let spare = answer.spare(params.handle).unwrap();
                            let n = chunk.min(incoming.len()).min(spare.len());
                            spare[..n].copy_from_slice(&incoming[..n]);
                            incoming.drain(..n);
                            answer.filled(params.handle, n);
                        }
                    }
                    LayYield::Write(params) => {
                        peer.asked.push("write");
                        peer.written.extend(params.bytes);

                        match fault {
                            Some(err) => answer.fail::<NetWrite>(err),
                            None => answer.reply(LayOutput::Write(Ok(()))),
                        }
                    }
                    LayYield::Close(handle) => {
                        peer.asked.push("close");
                        answer.buffers().remove(handle);

                        match fault {
                            Some(err) => answer.fail::<NetClose>(err),
                            None => answer.reply(LayOutput::Close(Ok(()))),
                        }
                    }
                    LayYield::TlsUpgrade(_) => {
                        peer.asked.push("upgrade");
                        answer.reply(LayOutput::TlsUpgrade(Ok(())));
                    }
                    LayYield::Sleep(_) => {
                        peer.asked.push("sleep");

                        match fault {
                            Some(_) => answer.reply(LayOutput::Sleep(Err(Interrupted))),
                            None => answer.reply(LayOutput::Sleep(Ok(()))),
                        }
                    }
                }
            }
            PumpState::Complete(output) => break output,
        }
    };

    (output, peer)
}

/// Reads one line through `read_until`.
async fn line(io: Io<Lay>) -> Result<Vec<u8>, NetError> {
    io.read_until(H, |mut view| {
        let data = view.data();
        let end = data.iter().position(|byte| *byte == b'\n')?;
        view.consume(end + 1);
        Some(data[..end].to_vec())
    })
    .await
}

/// IMAP's continuation request and an EXISTS in one read, two layers
/// deep, each layer's buffer smaller than the read: the coroutine peeks
/// between the two lines, and must reach the second without a read the
/// peer, waiting for DONE, would never answer.
#[test]
fn data_riding_with_a_reply_crosses_two_layers() {
    let inner = async {
        let first = line(IO).await?;
        let unread = IO.peek(H, |view| view.data().len()).await;
        let second = line(IO).await?;
        Ok::<_, NetError>((first, unread, second))
    };

    let inner = pin!(inner);
    let one = pin!(relay(inner, ReadBuffer::new(8, 64)));
    let deep = relay(one, ReadBuffer::new(8, 64));
    let (out, peer) = peer(deep, b"+ idling\n* 2 EXISTS\n", 4096, None);

    assert_eq!(peer.stalled, 0, "asked {:?}", peer.asked);
    let (first, _, second) = out.unwrap();
    assert_eq!(first, b"+ idling");
    assert_eq!(second, b"* 2 EXISTS");
}

/// A cipher layer between plain relays, for reads of 1, 3 and 64 bytes:
/// the coroutine sees the peer's plaintext, the peer receives the
/// ciphered command, and no read waits on the silent peer.
#[test]
fn a_cipher_between_relays_whatever_the_chunking() {
    let ciphered: Vec<u8> = b"220 ready\n250 ok\n".iter().map(|b| b ^ 0x5a).collect();

    for chunk in [1, 3, 64] {
        let inner = async {
            IO.write(H, &[b"EHLO\n"]).await?;
            Ok::<_, NetError>((line(IO).await?, line(IO).await?))
        };

        let inner = pin!(inner);
        let relayed = pin!(relay(inner, ReadBuffer::new(4, 64)));
        let cipher = pin!(xor(relayed, 0x5a));
        let deep = relay(cipher, ReadBuffer::new(4, 64));
        let (out, peer) = peer(deep, &ciphered, chunk, None);

        assert_eq!(peer.stalled, 0, "chunk {chunk}, asked {:?}", peer.asked);
        let (first, second) = out.unwrap();
        assert_eq!(first, b"220 ready", "chunk {chunk}");
        assert_eq!(second, b"250 ok", "chunk {chunk}");
        let written: Vec<u8> = peer.written.iter().map(|b| b ^ 0x5a).collect();
        assert_eq!(written, b"EHLO\n", "chunk {chunk}");
    }
}

/// Each failure the peer answers, at each request, reaches the coroutine
/// three layers up as the same error kind, its source whole, and nothing
/// is asked after it.
#[test]
fn failures_cross_three_layers_and_stop_there() {
    let errors = [
        NetError::Interrupted,
        NetError::TimedOut,
        NetError::Eof,
        NetError::failed(io::Error::other("reset")),
    ];

    for err in errors {
        for at in 0..4 {
            let inner = async {
                IO.write(H, &[b"x"]).await?;
                let timeout = Duration::from_secs(1);
                let data = IO.read_timeout(H, timeout, |view| view.data().to_vec());
                let data = data.await?;
                IO.close(H).await?;
                let slept = IO
                    .r#yield::<Sleep, _, _>(Duration::from_secs(1), |r| r)
                    .await;
                slept.map_err(|_| NetError::Interrupted)?;
                Ok::<_, NetError>(data)
            };

            let inner = pin!(inner);
            let one = pin!(relay(inner, ReadBuffer::new(4, 4)));
            let two = pin!(relay(one, ReadBuffer::new(4, 4)));
            let deep = relay(two, ReadBuffer::new(4, 4));
            let (out, peer) = peer(deep, b"y", 4096, Some((at, err.clone())));

            assert_eq!(
                peer.asked.len(),
                at + 1,
                "{err:?} at {at}: {:?}",
                peer.asked
            );

            let got = out.unwrap_err();
            let expected = match at {
                3 => NetError::Interrupted,
                _ => err.clone(),
            };
            assert_eq!(
                mem::discriminant(&got),
                mem::discriminant(&expected),
                "{err:?} at {at}"
            );

            let source = got.source().map(ToString::to_string);
            let expected = expected.source().map(ToString::to_string);
            assert_eq!(source, expected, "{err:?} at {at}");
        }
    }
}

/// A close forwarded through three layers over lent buffers forgets the
/// stream's bytes at every level.
#[test]
fn a_close_forgets_the_stream_at_every_level() {
    let mut buffers = [
        ReadBuffer::new(8, 8),
        ReadBuffer::new(8, 8),
        ReadBuffer::new(8, 8),
    ];
    let [a, b, c] = &mut buffers;

    let inner = async {
        let first = IO.read(H, |view| view.data().to_vec()).await;
        IO.close(H).await?;
        first
    };

    let (first, peer) = {
        let inner = pin!(inner);
        let one = pin!(relay(inner, &mut *a));
        let two = pin!(relay(one, &mut *b));
        peer(relay(two, &mut *c), b"abc", 4096, None)
    };

    assert_eq!(first.unwrap(), b"abc");
    assert_eq!(peer.asked, ["read", "close"]);
    assert!(buffers.iter().all(ReadBuffer::is_empty));
}
