//! # Application catalogue
//!
//! Catalogues declared with `app!` over a net module: a library coroutine
//! reaching it with no match written, a connect fronted by a coroutine
//! deciding the route from the environment and opening the stream below,
//! an override, a stream out of step closed back in step through a run,
//! and one net module owning streams and datagram sockets alike.

use std::{
    collections::VecDeque,
    error::Error,
    future::Future,
    panic::{self, AssertUnwindSafe},
};

use io_free::{
    buffer::{Handle, HostBuffers, ReadBuffers},
    forward::{Forward, owned},
    io::Io,
    pump::Answer,
    run::Run,
    slot::Route,
    vocab::{Request, Yields},
};
use io_net::{
    NetAsk, NetError, NetIo, NetOutOfStep, NetRead,
    connect::{NetConnect, NetEndpoint, NetProfile},
};

/// Reads an environment variable, a request of this test alone: served
/// alone, it is its own slot.
pub enum EnvGet {}

impl Request for EnvGet {
    type Params = String;
    type Output<'a> = Option<String>;
}

impl Route for EnvGet {
    type Slot = EnvGet;
}

/// Asked again one level down, its reply going up as is.
impl Forward for EnvGet {
    fn forward<V, W, B>(
        io: Io<V>,
        ask: String,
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

/// Reads the variable `name`.
async fn env_get<V: Yields<EnvGet>>(io: Io<V>, name: &str) -> Option<String> {
    io.r#yield::<EnvGet, _, _>(String::from(name), |value| value)
        .await
}

/// A scripted peer and the plain host serving the `Net` group over it.
mod peer {
    use std::collections::VecDeque;

    use io_free::{
        buffer::{Handle, HostBuffers},
        pump::Answer,
        vocab::Yields,
    };
    use io_net::{
        NetAnswer, NetClose, NetIo, NetRead, NetWrite, NetYield,
        connect::{NetConnect, NetEndpoint, NetOpen},
    };

    /// What the host saw, and what its peer sends, one entry per read.
    #[derive(Default)]
    pub struct NetPeer {
        pub reads: VecDeque<&'static [u8]>,
        pub seen: Vec<String>,
        pub next: u32,
    }

    impl NetPeer {
        /// Answers a stream request: a silent peer panics, as a host
        /// giving up mid-command.
        pub fn answer<V, B>(&mut self, ask: NetYield, mut answer: Answer<'_, V, B>)
        where
            V: Yields<NetOpen> + NetIo,
            B: HostBuffers,
        {
            match ask {
                NetYield::Connect(to) => {
                    self.next += 1;
                    self.seen.push(format!("connect {}", name(&to.endpoint)));
                    answer.reply(<V as Yields<NetConnect>>::reply(Ok(Handle(self.next))));
                }
                NetYield::Open(to) => {
                    self.next += 1;
                    self.seen.push(format!("open {}", name(&to.endpoint)));
                    answer.reply(<V as Yields<NetOpen>>::reply(Ok(Handle(self.next))));
                }
                NetYield::Write(params) => {
                    let line = String::from_utf8_lossy(&params.bytes);
                    self.seen
                        .push(format!("write {} {}", params.handle.0, line.trim()));
                    answer.reply(<V as Yields<NetWrite>>::reply(Ok(())));
                }
                NetYield::Read(params) => {
                    let handle = params.handle;
                    self.seen.push(format!("read {}", handle.0));
                    let bytes = self.reads.pop_front().expect("peer silent");

                    let spare = match answer.spare(handle) {
                        Ok(spare) => spare,
                        Err(full) => return answer.fail::<NetRead>(full.into()),
                    };

                    let (now, later) = bytes.split_at(bytes.len().min(spare.len()));
                    spare[..now.len()].copy_from_slice(now);

                    if !later.is_empty() {
                        self.reads.push_front(later);
                    }

                    answer.filled(handle, now.len());
                }
                NetYield::Close(handle) => {
                    self.seen.push(format!("close {}", handle.0));
                    answer.reply(<V as Yields<NetClose>>::reply(Ok(())));
                }
                _ => panic!("unexpected stream request"),
            }
        }
    }

    pub fn name(endpoint: &NetEndpoint) -> String {
        match endpoint {
            NetEndpoint::Tcp { host, port } => format!("{host}:{port}"),
            _ => String::from("unix"),
        }
    }
}

/// A net module deciding each connection's route from the environment:
/// direct, or through a line-based proxy named by `PROXY`.
mod net_proxy {
    use std::future::Future;

    use io_free::{
        app::{self, Serve},
        buffer::{Handle, HostBuffers},
        io::Io,
        pump::Answer,
        vocab::Yields,
    };
    use io_net::{
        Net, NetAsk, NetError, NetIo, NetOpenIo, NetSlot, NetYield,
        connect::{NetConnect, NetConnectTo, NetEndpoint},
    };

    use crate::{
        EnvGet, env_get,
        peer::{NetPeer, name},
    };

    /// What the peer of every stream sends.
    pub struct NetView {
        pub reads: Vec<&'static [u8]>,
    }

    /// The plain host, and the front deciding the route.
    pub struct NetProxy {
        pub host: NetPeer,
    }

    impl<'a> app::Module<'a> for NetProxy {
        type Vocab = Net;
        type View = &'a NetView;

        fn new(view: &'a NetView) -> Self {
            let host = NetPeer {
                reads: view.reads.iter().copied().collect(),
                ..Default::default()
            };

            Self { host }
        }
    }

    impl<V> Serve<Net, V> for NetProxy
    where
        V: NetIo + NetOpenIo + Yields<EnvGet>,
    {
        fn serve<B: HostBuffers>(&mut self, ask: NetYield, answer: Answer<'_, V, B>) {
            self.host.answer(ask, answer)
        }

        fn front(
            &self,
            io: Io<V>,
            ask: NetYield,
        ) -> Result<impl Future<Output = V::Output<'static>> + use<V>, NetYield> {
            match ask {
                NetYield::Connect(to) => {
                    Ok(async move { <V as Yields<NetConnect>>::reply(net_connect(io, to).await) })
                }
                ask => Err(ask),
            }
        }
    }

    /// Opens `to` directly, or through the proxy `PROXY` names.
    pub async fn net_connect<V>(io: Io<V>, to: NetConnectTo) -> Result<Handle, NetError>
    where
        V: NetOpenIo + Yields<EnvGet>,
    {
        let Some(proxy) = env_get(io, "PROXY").await else {
            return io.open(to.endpoint, to.profile).await;
        };

        let endpoint = NetEndpoint::Tcp {
            host: proxy,
            port: 1080,
        };

        let handle = io.open(endpoint, to.profile).await?;
        let tunnel = format!("CONNECT {}\n", name(&to.endpoint));
        io.write(handle, &[tunnel.as_bytes()]).await?;

        io.read_until(handle, |mut view| {
            let end = view.data().iter().position(|byte| *byte == b'\n')?;
            view.consume(end + 1);
            Some(())
        })
        .await?;

        Ok(handle)
    }

    /// The module `app!` reads.
    pub type Module<'a> = NetProxy;

    /// Its slot.
    pub type Slot = NetSlot;
}

/// An environment read from the configuration's own pairs.
mod env_map {
    use io_free::{
        app::{self, Serve},
        buffer::HostBuffers,
        pump::Answer,
        vocab::Yields,
    };

    use crate::EnvGet;

    /// The variables, as pairs.
    pub struct EnvView {
        pub vars: Vec<(&'static str, &'static str)>,
    }

    /// Answers from the view it borrows.
    pub struct EnvMap<'a> {
        vars: &'a [(&'static str, &'static str)],
    }

    impl<'a> app::Module<'a> for EnvMap<'a> {
        type Vocab = EnvGet;
        type View = &'a EnvView;

        fn new(view: &'a EnvView) -> Self {
            Self { vars: &view.vars }
        }
    }

    impl<V: Yields<EnvGet>> Serve<EnvGet, V> for EnvMap<'_> {
        fn serve<B: HostBuffers>(&mut self, name: String, answer: Answer<'_, V, B>) {
            let value = self.vars.iter().find(|(key, _)| *key == name);
            answer.reply(V::reply(value.map(|(_, value)| String::from(*value))));
        }
    }

    /// The module `app!` reads.
    pub type Module<'a> = EnvMap<'a>;

    /// Its slot.
    pub type Slot = EnvGet;
}

/// An empty environment, built from nothing.
mod env_none {
    use io_free::{
        app::{self, Serve},
        buffer::HostBuffers,
        pump::Answer,
        vocab::Yields,
    };

    use crate::EnvGet;

    /// Answers every variable as unset.
    pub struct EnvNone;

    impl app::Module<'_> for EnvNone {
        type Vocab = EnvGet;
        type View = ();

        fn new((): ()) -> Self {
            Self
        }
    }

    impl<V: Yields<EnvGet>> Serve<EnvGet, V> for EnvNone {
        fn serve<B: HostBuffers>(&mut self, _: String, answer: Answer<'_, V, B>) {
            answer.reply(V::reply(None));
        }
    }

    /// The module `app!` reads.
    pub type Module<'a> = EnvNone;

    /// Its slot.
    pub type Slot = EnvGet;
}

/// A net module serving the whole `Net` group from one handle table:
/// streams and datagram sockets numbered by one counter, closed alike.
mod net_table {
    use io_free::{
        app::{self, Serve},
        buffer::{Handle, HostBuffers},
        pump::Answer,
        vocab::Yields,
    };
    use io_net::{
        Net, NetAnswer, NetClose, NetIo, NetSlot, NetYield,
        connect::{NetConnect, NetOpen},
        datagram::{NetBind, NetBindData},
        tls::NetTlsAccept,
        wait::NetWait,
    };

    /// What the host saw, and the handles it holds.
    #[derive(Default)]
    pub struct NetTable {
        pub seen: Vec<String>,
        pub open: Vec<u32>,
        next: u32,
    }

    impl NetTable {
        fn mint(&mut self) -> Handle {
            self.next += 1;
            self.open.push(self.next);
            Handle(self.next)
        }
    }

    impl app::Module<'_> for NetTable {
        type Vocab = Net;
        type View = ();

        fn new((): ()) -> Self {
            Self::default()
        }
    }

    impl<V> Serve<Net, V> for NetTable
    where
        V: NetIo + Yields<NetOpen> + Yields<NetBind> + Yields<NetTlsAccept> + Yields<NetWait>,
    {
        fn serve<B: HostBuffers>(&mut self, ask: NetYield, mut answer: Answer<'_, V, B>) {
            match ask {
                NetYield::Connect(_) => {
                    let handle = self.mint();
                    self.seen.push(format!("connect {}", handle.0));
                    answer.reply(<V as Yields<NetConnect>>::reply(Ok(handle)));
                }
                NetYield::Bind(local) => {
                    let handle = self.mint();
                    self.seen.push(format!("bind {}", handle.0));
                    let bound = NetBindData { handle, local };
                    answer.reply(<V as Yields<NetBind>>::reply(Ok(bound)));
                }
                NetYield::TlsAccept(params) => {
                    self.seen.push(format!("accept {}", params.handle.0));
                    answer.reply(<V as Yields<NetTlsAccept>>::reply(Ok(())));
                }
                NetYield::Wait(wait) => {
                    let handle = *wait.handles.as_slice().last().unwrap();
                    self.seen.push(format!("wait {}", handle.0));
                    let spare = answer.spare(handle).unwrap();
                    spare[..4].copy_from_slice(b"ping");
                    let from = "192.0.2.9:3478".parse().unwrap();
                    answer.received(handle, from, 4, Default::default());
                }
                NetYield::Close(handle) => {
                    self.seen.push(format!("close {}", handle.0));
                    self.open.retain(|open| *open != handle.0);
                    answer.reply(<V as Yields<NetClose>>::reply(Ok(())));
                }
                _ => panic!("unexpected network request"),
            }
        }
    }

    /// The module `app!` reads.
    pub type Module<'a> = NetTable;

    /// Its slot.
    pub type Slot = NetSlot;
}

mod whole {
    io_free::app! {
        net: crate::net_table;
    }
}

mod direct {
    io_free::app! {
        net: crate::net_proxy;
        env: crate::env_none;
    }
}

mod proxied {
    io_free::app! {
        net: crate::net_proxy;
        env: crate::env_map;
    }
}

/// The application's configuration, with a projection per module view.
struct Config {
    net: net_proxy::NetView,
    env: env_map::EnvView,
}

impl AsRef<net_proxy::NetView> for Config {
    fn as_ref(&self) -> &net_proxy::NetView {
        &self.net
    }
}

impl AsRef<env_map::EnvView> for Config {
    fn as_ref(&self) -> &env_map::EnvView {
        &self.env
    }
}

fn config(reads: Vec<&'static [u8]>, proxy: bool) -> Config {
    let vars = match proxy {
        true => vec![("PROXY", "proxy.test")],
        false => Vec::new(),
    };

    Config {
        net: net_proxy::NetView { reads },
        env: env_map::EnvView { vars },
    }
}

/// A library's session: connects, reads a greeting line, says hello,
/// closes. Bounded by what it asks, never by a catalogue.
async fn hello<V: NetIo>(io: Io<V>) -> Result<String, NetError> {
    let handle = connect(io).await?;
    let greeting = line(io, handle).await?;
    io.write(handle, &[b"HI\n"]).await?;
    io.close(handle).await?;
    Ok(greeting)
}

async fn connect<V: Yields<NetConnect>>(io: Io<V>) -> Result<Handle, NetError> {
    let endpoint = NetEndpoint::Tcp {
        host: String::from("example.org"),
        port: 143,
    };

    io.connect(endpoint, NetProfile(0)).await
}

async fn line<V: Yields<NetRead>>(io: Io<V>, handle: Handle) -> Result<String, NetError> {
    io.read_until(handle, |mut view| {
        let end = view.data().iter().position(|byte| *byte == b'\n')?;
        let line = String::from_utf8_lossy(&view.data()[..end]).into_owned();
        view.consume(end + 1);
        Some(line)
    })
    .await
}

#[test]
fn a_library_coroutine_runs_on_the_catalogue() {
    let config = config(vec![b"* HELLO\n"], false);
    let mut app = direct::App::new(&config);

    let greeting = app.run(hello).unwrap();

    assert_eq!(greeting, "* HELLO");
    assert_eq!(
        app.modules.net.host.seen,
        ["open example.org:143", "read 1", "write 1 HI", "close 1"],
    );
}

/// The front's own requests reach the catalogue: the environment module
/// answers its `EnvGet`, the plain host its `NetOpen` and the tunnel's
/// bytes. The greeting came in the proxy's read and reaches the session
/// through the lent buffer, with no second read.
#[test]
fn a_connect_goes_through_the_net_module_front() {
    let config = config(vec![b"OK\n* HELLO\n"], true);
    let mut app = proxied::App::new(&config);

    let greeting = app.run(hello).unwrap();

    assert_eq!(greeting, "* HELLO");
    assert_eq!(
        app.modules.net.host.seen,
        [
            "open proxy.test:1080",
            "write 1 CONNECT example.org:143",
            "read 1",
            "write 1 HI",
            "close 1",
        ],
    );
}

/// The same coroutine on two catalogues differing by their environment
/// module only: one goes direct, the other through the proxy.
#[test]
fn an_overridden_module_answers_in_its_slot() {
    let config = config(vec![b"OK\n", b"* HELLO\n"], true);

    let mut direct = direct::App::new(&config);
    direct.run(connect).unwrap();

    let mut proxied = proxied::App::new(&config);
    proxied.run(connect).unwrap();

    assert_eq!(direct.modules.net.host.seen, ["open example.org:143"]);
    assert_eq!(
        proxied.modules.net.host.seen,
        [
            "open proxy.test:1080",
            "write 1 CONNECT example.org:143",
            "read 1",
        ],
    );
}

/// A host panicking mid-read drops the run: the stream is out of step,
/// refused unseen by the host, until a run closing it clears the mark.
#[test]
fn a_run_closing_a_stream_clears_its_out_of_step_mark() {
    let config = config(Vec::new(), false);
    let mut app = direct::App::new(&config);
    let handle = app.run(connect).unwrap();

    let unwound = panic::catch_unwind(AssertUnwindSafe(|| app.run(|io| line(io, handle))));
    assert!(unwound.is_err());
    assert!(app.buffers.out_of_step(handle));

    let err = app.run(|io| line(io, handle)).unwrap_err();
    let source = err.source().unwrap();
    assert_eq!(source.downcast_ref::<NetOutOfStep>(), Some(&NetOutOfStep));

    app.run(|io| io.close(handle)).unwrap();
    assert!(!app.buffers.out_of_step(handle));

    app.modules.net.host.reads = VecDeque::from([b"* BACK\n".as_slice()]);
    let greeting = app.run(|io| line(io, handle)).unwrap();

    assert_eq!(greeting, "* BACK");
    assert_eq!(
        app.modules.net.host.seen,
        ["open example.org:143", "read 1", "close 1", "read 1"],
    );
}

/// Replacing the buffers before the first run sizes every stream's.
#[test]
fn an_application_sizes_the_read_buffers() {
    let config = config(vec![b"* HELLO, A LONG GREETING\n"], false);
    let mut app = direct::App::new(&config);
    app.buffers = ReadBuffers::new(4, 8);

    let err = app.run(hello).unwrap_err();
    assert!(matches!(err, NetError::BufferFull(_)));
}

/// Streams, datagram sockets, TLS accept and the wait all reach the one net
/// module: a socket gets the next number of the same table, and `NetClose`
/// closes either kind.
#[test]
fn one_net_module_owns_streams_and_sockets() {
    use io_net::wait::{NetHandles, NetWaitFor, NetWoken};

    let mut app = whole::App::new(&());

    let datagram = app.run(|io| async move {
        let stream = connect(io).await?;
        let socket = io.bind("0.0.0.0:0".parse().unwrap()).await?.handle;
        io.tls_accept(stream, Vec::new()).await?;

        let mut handles = NetHandles::one(stream);
        handles.push(socket);
        let wait = NetWaitFor {
            handles,
            ..Default::default()
        };

        let datagram = io
            .wait(wait, |wake| match wake.woken {
                NetWoken::Datagram { view, .. } => view.data().to_vec(),
                _ => Vec::new(),
            })
            .await?;

        io.close(socket).await?;
        io.close(stream).await?;
        Ok::<_, NetError>(datagram)
    });

    assert_eq!(datagram.unwrap(), b"ping");
    assert!(app.modules.net.open.is_empty());
    assert_eq!(
        app.modules.net.seen,
        [
            "connect 1",
            "bind 2",
            "accept 1",
            "wait 2",
            "close 2",
            "close 1"
        ],
    );
}

io_free::vocab! {
    Inner, InnerYield, InnerOutput {
        Open(io_net::connect::NetOpen),
        Env(EnvGet),
    }
}

/// A layer run on the catalogue passes opens and environment reads down as
/// they are.
#[test]
fn a_layer_forwards_an_open_into_the_catalogue() {
    use std::pin::pin;

    use io_free::pump::{Pump, PumpState};

    let config = config(Vec::new(), true);
    let mut app = proxied::App::new(&config);

    let inner = |io: Io<Inner>| async move {
        let handle = io.open(NetEndpoint::Unix(String::from("/run/x")), NetProfile(0));
        let handle = handle.await.unwrap();
        (handle, env_get(io, "PROXY").await)
    };

    let output = app.run(|io| async move {
        let inner = pin!(inner(Io::new()));
        let mut buffers = ReadBuffers::new(0, 0);
        let mut pump = Pump::<Inner, _, _>::new(inner, &mut buffers);

        loop {
            match pump.resume() {
                PumpState::Yielded { request, answer } => request.forward(io, answer).await,
                PumpState::Complete(output) => break output,
            }
        }
    });

    assert_eq!(output, (Handle(1), Some(String::from("proxy.test"))));
    assert_eq!(app.modules.net.host.seen, ["open unix"]);
}
