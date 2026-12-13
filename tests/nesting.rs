//! # Nesting
//!
//! Layers composed: pumps in pumps several levels deep, against a peer
//! that sends each reply once and then waits, as a socket does.

use std::{
    error::Error,
    future::Future,
    pin::{Pin, pin},
};

use io_free::{
    buffer::{Handle, HostBuffers, ReadBuffer},
    forward::Relay,
    io::Io,
    pump::{Pump, PumpState},
    vocab,
    vocab::Vocab,
};
use io_net::{NetAnswer, NetAsk, NetError, NetRead, NetWrite, tls::*};

/// The certificate name every upgrade asks, which the peer checks arrives
/// through the layers as asked.
const TARGET: &str = "smtp.example.org";

/// The ALPN protocol every upgrade offers, checked the same way.
const ALPN: &str = "smtp";

const IO: Io<Lay> = Io::new();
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

/// A layer passing every request of `inner`, a coroutine over `W` pinned by
/// the caller, down to `V`, over `buffer`: written once for any vocabulary.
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

/// A layer passing every request of `inner`, pinned by the caller, down,
/// over `buffer`.
async fn relay<F: Future, B: HostBuffers>(inner: Pin<&mut F>, buffer: B) -> F::Output {
    relay_any(IO, IO, inner, buffer).await
}

/// What the peer saw.
#[derive(Debug, Default)]
struct Peer {
    /// Every request asked, in order.
    asked: Vec<&'static str>,
    /// Reads asked while the peer had nothing left to send: on a socket,
    /// each blocks until the peer speaks again, which it never does.
    stalled: usize,
    /// Every byte written to the peer.
    written: Vec<u8>,
}

/// A peer sending `incoming` in reads of at most `chunk` bytes, then
/// nothing: a read past it is a stall, answered `Interrupted` so the
/// coroutine stops.
fn peer<F: Future>(coroutine: F, incoming: &[u8], chunk: usize) -> (F::Output, Peer) {
    let coroutine = pin!(coroutine);
    let mut pump = Pump::<Lay, _, _>::new(coroutine, ReadBuffer::new(4096, 4096));
    let mut incoming = incoming.to_vec();
    let mut peer = Peer::default();

    let output = loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                mut answer,
            } => match ask {
                LayYield::Read(_) if incoming.is_empty() => {
                    peer.asked.push("read");
                    peer.stalled += 1;
                    answer.fail::<NetRead>(NetError::Interrupted);
                }
                LayYield::Read(params) => {
                    peer.asked.push("read");
                    let spare = answer.spare(params.handle).unwrap();
                    let n = chunk.min(incoming.len()).min(spare.len());
                    spare[..n].copy_from_slice(&incoming[..n]);
                    incoming.drain(..n);
                    answer.filled(params.handle, n);
                }
                LayYield::Write(params) => {
                    peer.asked.push("write");
                    peer.written.extend(params.bytes);
                    answer.reply(LayOutput::Write(Ok(())));
                }
                LayYield::TlsUpgrade(params) => {
                    assert_eq!(params.host, TARGET);
                    assert_eq!(params.alpn, [ALPN]);
                    peer.asked.push("upgrade");
                    answer.reply(LayOutput::TlsUpgrade(Ok(())));
                }
            },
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

/// A reply coming in one read, larger than the layer's buffer is yet but
/// within its limit: what the forwarded read did not copy waits below,
/// and the next forwarded read must take it instead of asking the peer.
#[test]
fn a_forwarded_read_takes_the_bytes_left_below_first() {
    let inner = pin!(line(IO));
    let layer = relay(inner, ReadBuffer::new(4, 64));
    let (line, peer) = peer(layer, b"250 hello world\n", 4096);

    assert_eq!(peer.stalled, 0, "asked {:?}", peer.asked);
    assert_eq!(line.unwrap(), b"250 hello world");
}

/// Two replies in one read, the layer's buffer at its limit holding the
/// first only: the second waits below and must be read from there.
#[test]
fn a_second_reply_left_below_is_read_without_the_peer() {
    let inner = pin!(async { (line(IO).await, line(IO).await) });
    let layer = relay(inner, ReadBuffer::new(4, 4));
    let ((first, second), peer) = peer(layer, b"ab\ncd\n", 4096);

    assert_eq!(peer.stalled, 0, "asked {:?}", peer.asked);
    assert_eq!(peer.asked, ["read"]);
    assert_eq!(first.unwrap(), b"ab");
    assert_eq!(second.unwrap(), b"cd");
}

/// Lines exchanged three layers deep, for every chunking of the peer:
/// the same lines, the same bytes written, never a stall.
#[test]
fn three_layers_deep_lose_nothing_whatever_the_chunking() {
    let incoming = b"220 ready\n250-a\n250 b\n221 bye\n";

    for chunk in 1..=incoming.len() {
        let inner = async {
            let mut lines = Vec::new();

            for command in [&b"EHLO\n"[..], b"QUIT\n"] {
                IO.write(H, &[command]).await?;
                lines.push(line(IO).await?);
            }

            lines.push(line(IO).await?);
            lines.push(line(IO).await?);
            Ok::<_, NetError>(lines)
        };

        let inner = pin!(inner);
        let one = pin!(relay(inner, ReadBuffer::new(4, 64)));
        let two = pin!(relay(one, ReadBuffer::new(4, 64)));
        let deep = relay(two, ReadBuffer::new(4, 64));
        let (lines, peer) = peer(deep, incoming, chunk);

        assert_eq!(peer.stalled, 0, "chunk {chunk}, asked {:?}", peer.asked);
        assert_eq!(peer.written, b"EHLO\nQUIT\n", "chunk {chunk}");
        let lines = lines.unwrap();
        let expected: [&[u8]; 4] = [b"220 ready", b"250-a", b"250 b", b"221 bye"];
        assert_eq!(lines, expected, "chunk {chunk}");
    }
}

/// Reads a line, then upgrades the stream, then reads what comes over
/// TLS.
async fn line_then_upgrade(io: Io<Lay>) -> Result<Vec<u8>, NetError> {
    line(io).await?;
    io.tls_upgrade(H, TARGET.into(), vec![ALPN.into()]).await?;
    io.read(H, |view| view.data().to_vec()).await
}

/// How many unread bytes refused the upgrade, if `err` is that refusal.
fn refused(err: &NetError) -> Option<usize> {
    let unread = err.source()?.downcast_ref::<TlsUpgradeUnread>()?;
    Some(unread.0)
}

/// Plaintext the peer sent past the line, read with it and left unread,
/// would be read as if it came over TLS: the upgrade is refused before
/// the host sees it.
#[test]
fn an_upgrade_over_unread_bytes_is_refused() {
    let (out, peer) = peer(line_then_upgrade(IO), b"220\nEVIL", 4096);

    assert_eq!(peer.asked, ["read"]);
    assert_eq!(refused(&out.unwrap_err()), Some(4));
}

/// The same through a layer whose buffer holds the line only: the
/// plaintext waits below, out of the coroutine's sight, where the
/// forwarded upgrade must see it.
#[test]
fn a_forwarded_upgrade_over_bytes_left_below_is_refused() {
    let inner = pin!(line_then_upgrade(IO));
    let layer = relay(inner, ReadBuffer::new(4, 4));
    let (out, peer) = peer(layer, b"220\nEVIL", 4096);

    assert_eq!(peer.asked, ["read"]);
    assert_eq!(refused(&out.unwrap_err()), Some(4));
}

/// With nothing unread at any level, the upgrade reaches the peer through
/// the layers and the coroutine reads on.
#[test]
fn a_clean_upgrade_crosses_the_layers() {
    let inner = pin!(line_then_upgrade(IO));
    let one = pin!(relay(inner, ReadBuffer::new(4, 4)));
    let deep = relay(one, ReadBuffer::new(4, 64));
    let (out, peer) = peer(deep, b"220\n", 4096);

    assert_eq!(peer.asked, ["read", "upgrade", "read"]);
    assert_eq!(peer.stalled, 1);
    assert!(matches!(out, Err(NetError::Interrupted)), "{out:?}");
}

/// The end of the stream below, after the last bytes, reaches the inner
/// coroutine through two layers once those bytes are taken.
#[test]
fn the_end_of_the_stream_crosses_the_layers() {
    let inner = pin!(async { (line(IO).await, line(IO).await) });
    let one = pin!(relay(inner, ReadBuffer::new(2, 64)));
    let deep = relay(one, ReadBuffer::new(2, 64));

    let coroutine = pin!(deep);
    let mut pump = Pump::<Lay, _, _>::new(coroutine, ReadBuffer::new(64, 64));
    let mut reads = 0;

    let output = loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                mut answer,
            } => {
                let LayYield::Read(params) = ask else {
                    panic!("unexpected request");
                };

                reads += 1;
                let bytes: &[u8] = if reads == 1 { b"one\ntw" } else { b"" };
                answer.spare(params.handle).unwrap()[..bytes.len()].copy_from_slice(bytes);
                answer.filled(params.handle, bytes.len());
            }
            PumpState::Complete(output) => break output,
        }
    };

    let (first, second) = output;
    assert_eq!(first.unwrap(), b"one");
    assert!(matches!(second, Err(NetError::Eof)), "{second:?}");
    assert_eq!(reads, 2);
}

/// One generic relay runs a coroutine over a vocabulary of its own above a
/// larger one.
#[test]
fn a_relay_is_written_once_for_any_vocabulary() {
    let inner = async {
        let io = Io::<Lines>::new();
        io.write(H, &[b"EHLO\n"]).await?;
        io.read_until(H, |mut view| {
            let data = view.data();
            let end = data.iter().position(|byte| *byte == b'\n')?;
            view.consume(end + 1);
            Some(data[..end].to_vec())
        })
        .await
    };

    let inner = pin!(inner);
    let layer = relay_any(Io::<Lines>::new(), IO, inner, ReadBuffer::new(4, 64));
    let (out, peer) = peer(layer, b"250 hello\n", 4096);

    assert_eq!(out.unwrap(), b"250 hello");
    assert_eq!(peer.written, b"EHLO\n");
    assert_eq!(peer.asked, ["write", "read"]);
}

/// Layers keep a coroutine `Send`, so a multi-thread runtime can move it.
#[test]
fn a_coroutine_through_layers_stays_send() {
    fn send<T: Send>(_: &T) {}

    let inner = pin!(line_then_upgrade(IO));
    let one = pin!(relay(inner, ReadBuffer::new(4, 4)));
    let deep = relay(one, ReadBuffer::new(4, 4));
    send(&deep);
}
