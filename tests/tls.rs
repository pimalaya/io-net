//! # TLS sessions
//!
//! What reaches the host of a TLS session: through a proxy layer, the
//! certificate name and the application protocols the session asked; on a
//! server, the protocols it accepts, never over plaintext left unread.

use std::{
    error::Error,
    future::Future,
    pin::{Pin, pin},
};

use io_free::{
    buffer::{Handle, ReadBuffer},
    io::Io,
    pump::{Pump, PumpState},
    vocab,
    vocab::Yields,
};
use io_net::{
    NetAnswer, NetAsk, NetError, NetRead, NetWrite,
    connect::{NetConnect, NetConnectTo, NetEndpoint, NetProfile},
    tls::{NetTlsAccept, NetTlsAcceptParams, NetTlsUpgrade, NetTlsUpgradeParams, TlsUpgradeUnread},
};

const H: Handle = Handle(0);

vocab! {
    Session, SessionYield, SessionOutput {
        Connect(NetConnect),
        Write(NetWrite),
    }
}

vocab! {
    Wire, WireYield, WireOutput {
        Read(NetRead),
        Write(NetWrite),
        Connect(NetConnect),
        TlsUpgrade(NetTlsUpgrade),
    }
}

/// An IMAPS session: implicit TLS, then one command.
async fn session(io: Io<Session>) -> Result<(), NetError> {
    let endpoint = NetEndpoint::Tls {
        host: "imap.example.org".into(),
        port: 993,
        alpn: vec!["imap".into()],
    };
    let handle = io.connect(endpoint, NetProfile::default()).await?;
    io.write(handle, &[b"A1 NOOP\r\n"]).await
}

/// An HTTP CONNECT proxy written as a layer: an implicit TLS connect of
/// `inner`, pinned by the caller, becomes a TCP connect to the proxy, a
/// tunnel, then a TLS upgrade, over a buffer lent for the stream's life.
async fn proxy<F>(io: Io<Wire>, inner: Pin<&mut F>, buffer: &mut ReadBuffer) -> F::Output
where
    F: Future<Output = Result<(), NetError>>,
{
    let mut pump = Pump::<Session, _, _>::new(inner, buffer);

    loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                answer,
            } => {
                let SessionYield::Connect(NetConnectTo {
                    endpoint: NetEndpoint::Tls { host, port, alpn },
                    profile,
                }) = ask
                else {
                    ask.forward(io, answer).await;
                    continue;
                };

                let endpoint = NetEndpoint::Tcp {
                    host: "proxy.example.net".into(),
                    port: 3128,
                };
                let handle = io.connect(endpoint, profile).await?;
                let tunnel = format!("CONNECT {host}:{port} HTTP/1.1\r\n\r\n");
                io.write(handle, &[tunnel.as_bytes()]).await?;
                let established = io.read_until(handle, |mut view| {
                    let data = view.data();
                    let end = data.windows(4).position(|w| w == b"\r\n\r\n")?;
                    view.consume(end + 4);
                    Some(data.starts_with(b"HTTP/1.1 200"))
                });
                assert!(established.await?);
                io.tls_upgrade(handle, host, alpn).await?;
                answer.reply(SessionOutput::Connect(Ok(handle)));
            }
            PumpState::Complete(output) => break output,
        }
    }
}

#[test]
fn a_tls_upgrade_through_a_proxy_names_the_target() {
    let mut buffer = ReadBuffer::new(64, 64);
    let inner = pin!(session(Io::new()));
    let coroutine = pin!(proxy(Io::new(), inner, &mut buffer));
    let mut pump = Pump::<Wire, _, _>::new(coroutine, ReadBuffer::new(64, 64));
    let mut upgrades = Vec::new();

    let output = loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                answer,
            } => match ask {
                WireYield::Connect(NetConnectTo { endpoint, .. }) => {
                    assert!(matches!(endpoint, NetEndpoint::Tcp { port: 3128, .. }));
                    answer.reply(WireOutput::Connect(Ok(Handle(1))));
                }
                WireYield::Write(_) => answer.reply(WireOutput::Write(Ok(()))),
                WireYield::Read(params) => {
                    let mut answer = answer;
                    let reply = b"HTTP/1.1 200 Connection established\r\n\r\n";
                    answer.spare(params.handle).unwrap()[..reply.len()].copy_from_slice(reply);
                    answer.filled(params.handle, reply.len());
                }
                WireYield::TlsUpgrade(ask) => {
                    upgrades.push(ask);
                    answer.reply(WireOutput::TlsUpgrade(Ok(())));
                }
            },
            PumpState::Complete(output) => break output,
        }
    };

    output.unwrap();
    let upgrade = NetTlsUpgradeParams {
        handle: Handle(1),
        host: "imap.example.org".into(),
        alpn: vec![String::from("imap")],
    };

    assert_eq!(upgrades, [upgrade]);
}

vocab! {
    Server, ServerYield, ServerOutput {
        Read(NetRead),
        Write(NetWrite),
        TlsAccept(NetTlsAccept),
    }
}

vocab! {
    Below, BelowYield, BelowOutput {
        Read(NetRead),
        Write(NetWrite),
        TlsAccept(NetTlsAccept),
    }
}

/// An SMTP server answering STARTTLS: it reads the command, says it is
/// ready, then accepts TLS, accepting `smtp` through ALPN.
async fn starttls<V>(io: Io<V>) -> Result<(), NetError>
where
    V: Yields<NetRead> + Yields<NetWrite> + Yields<NetTlsAccept>,
{
    let line = io.read_until(H, |mut view| {
        let data = view.data();
        let end = data.iter().position(|byte| *byte == b'\n')?;
        view.consume(end + 1);
        Some(())
    });

    line.await?;
    io.write(H, &[b"220 Ready to start TLS\r\n"]).await?;
    io.tls_accept(H, vec!["smtp".into()]).await
}

/// What a host serving `starttls` saw: the accepts it was asked.
#[derive(Debug, Default)]
struct Seen {
    accepts: Vec<NetTlsAcceptParams>,
}

/// Drives `coroutine` over `Server`, the client sending `sent` at once.
fn serve<F: Future<Output = Result<(), NetError>>>(coroutine: F, sent: &[u8]) -> (F::Output, Seen) {
    let coroutine = pin!(coroutine);
    let mut pump = Pump::<Server, _, _>::new(coroutine, ReadBuffer::new(64, 64));
    let mut seen = Seen::default();
    let mut sent = Some(sent);

    let output = loop {
        match pump.resume() {
            PumpState::Yielded { request, answer } => match request {
                ServerYield::Read(params) => {
                    let mut answer = answer;
                    let bytes = sent.take().unwrap_or_default();
                    answer.spare(params.handle).unwrap()[..bytes.len()].copy_from_slice(bytes);
                    answer.filled(params.handle, bytes.len());
                }
                ServerYield::Write(_) => answer.reply(ServerOutput::Write(Ok(()))),
                ServerYield::TlsAccept(ask) => {
                    seen.accepts.push(ask);
                    answer.reply(ServerOutput::TlsAccept(Ok(())));
                }
            },
            PumpState::Complete(output) => break output,
        }
    };

    (output, seen)
}

/// A server accepting TLS asks its handle and the ALPN protocols it
/// accepts, nothing of a client's: no certificate name.
#[test]
fn a_server_accepts_tls_with_its_protocols() {
    let (output, seen) = serve(starttls(Io::<Server>::new()), b"STARTTLS\r\n");

    output.unwrap();
    assert_eq!(
        seen.accepts,
        [NetTlsAcceptParams {
            handle: H,
            alpn: vec![String::from("smtp")],
        }]
    );
}

/// A client pipelining plaintext past STARTTLS (CVE-2011-0411): those
/// bytes would be read as if they came over TLS, so the accept is refused
/// before the host sees it.
#[test]
fn an_accept_over_unread_bytes_is_refused() {
    let sent = b"STARTTLS\r\nMAIL FROM:<evil@example.org>\r\n";
    let (output, seen) = serve(starttls(Io::<Server>::new()), sent);

    let err = output.unwrap_err();
    let unread = err.source().unwrap().downcast_ref::<TlsUpgradeUnread>();
    assert_eq!(unread, Some(&TlsUpgradeUnread(30)));
    assert!(seen.accepts.is_empty());
}

/// A layer forwarding every request of a server below: the accept goes
/// down with its protocols, and is refused there while plaintext waits
/// below, out of the inner coroutine's sight.
async fn relay<F: Future>(
    io: Io<Server>,
    inner: Pin<&mut F>,
    buffer: &mut ReadBuffer,
) -> F::Output {
    let mut pump = Pump::<Below, _, _>::new(inner, buffer);

    loop {
        match pump.resume() {
            PumpState::Yielded { request, answer } => request.forward(io, answer).await,
            PumpState::Complete(output) => break output,
        }
    }
}

#[test]
fn a_forwarded_accept_goes_down_as_asked() {
    let mut buffer = ReadBuffer::new(64, 64);
    let inner = pin!(starttls(Io::<Below>::new()));
    let layer = relay(Io::new(), inner, &mut buffer);
    let (output, seen) = serve(layer, b"STARTTLS\r\n");

    output.unwrap();
    assert_eq!(
        seen.accepts,
        [NetTlsAcceptParams {
            handle: H,
            alpn: vec![String::from("smtp")],
        }]
    );
}

#[test]
fn a_forwarded_accept_over_bytes_left_below_is_refused() {
    let mut buffer = ReadBuffer::new(10, 10);
    let inner = pin!(starttls(Io::<Below>::new()));
    let layer = relay(Io::new(), inner, &mut buffer);
    let (output, seen) = serve(layer, b"STARTTLS\r\nEVIL");

    let err = output.unwrap_err();
    let unread = err.source().unwrap().downcast_ref::<TlsUpgradeUnread>();
    assert_eq!(unread, Some(&TlsUpgradeUnread(4)));
    assert!(seen.accepts.is_empty());
}
