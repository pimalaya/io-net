//! # Asynchronous catalogue
//!
//! A catalogue declared with `app_async!` over hand-written asynchronous
//! modules, run by a minimal executor: a connect fronted by a decision
//! coroutine boxed once per run, a run future that is `Send`, and a run
//! dropped mid-read whose stream a run closing it brings back in step.

use std::{
    collections::VecDeque,
    error::Error,
    future::Future,
    pin::pin,
    task::{Context, Poll, Waker},
};

use io_free::{
    buffer::Handle,
    io::Io,
    run::RunAsync,
    slot::Route,
    vocab::{Request, Yields},
};
use io_net::{
    NetAsk, NetError, NetOutOfStep, NetRead,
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

/// A net module answering after a pending poll, with a front opening each
/// connection to the endpoint `TARGET` names, or the one asked.
mod net_async {
    use std::{collections::VecDeque, future::Future, task::Poll};

    use io_free::{
        app::{self, ServeAsync},
        buffer::{Handle, HostBuffers},
        io::Io,
        pump::Answer,
        vocab::Yields,
    };
    use io_net::{
        Net, NetAnswer, NetAsk, NetClose, NetIo, NetOpenIo, NetSlot, NetYield,
        connect::{NetConnect, NetEndpoint, NetOpen},
    };

    use crate::EnvGet;

    /// What the host saw, and what its peer sends, one entry per read.
    #[derive(Default)]
    pub struct NetAsync {
        pub reads: VecDeque<&'static [u8]>,
        pub seen: Vec<String>,
        next: u32,
    }

    impl app::Module<'_> for NetAsync {
        type Vocab = Net;
        type View = ();

        fn new((): ()) -> Self {
            Self::default()
        }
    }

    impl<V> ServeAsync<Net, V> for NetAsync
    where
        V: NetIo + NetOpenIo + Yields<EnvGet>,
    {
        async fn serve<B: HostBuffers>(&mut self, ask: NetYield, mut answer: Answer<'_, V, B>) {
            let mut polled = false;

            let reads = &self.reads;
            let ready = std::future::poll_fn(|_| match polled && !reads.is_empty() {
                true => Poll::Ready(()),
                false => {
                    polled = true;
                    Poll::Pending
                }
            });

            match ask {
                NetYield::Open(to) => {
                    self.next += 1;

                    if let NetEndpoint::Unix(path) = to.endpoint {
                        self.seen.push(format!("open {path}"));
                    }

                    answer.reply(<V as Yields<NetOpen>>::reply(Ok(Handle(self.next))));
                }
                NetYield::Read(params) => {
                    ready.await;
                    let bytes = self.reads.pop_front().unwrap();
                    self.seen.push(format!("read {}", params.handle.0));
                    answer.spare(params.handle).unwrap()[..bytes.len()].copy_from_slice(bytes);
                    answer.filled(params.handle, bytes.len());
                }
                NetYield::Close(handle) => {
                    self.seen.push(format!("close {}", handle.0));
                    answer.reply(<V as Yields<NetClose>>::reply(Ok(())));
                }
                _ => panic!("unexpected stream request"),
            }
        }

        fn front(
            &self,
            io: Io<V>,
            ask: NetYield,
        ) -> Result<impl Future<Output = V::Output<'static>> + use<V>, NetYield> {
            match ask {
                NetYield::Connect(to) => Ok(async move {
                    let target = String::from("TARGET");
                    let endpoint = match io.r#yield::<EnvGet, _, _>(target, |v| v).await {
                        Some(path) => NetEndpoint::Unix(path),
                        None => to.endpoint,
                    };

                    <V as Yields<NetConnect>>::reply(io.open(endpoint, to.profile).await)
                }),
                ask => Err(ask),
            }
        }
    }

    /// The module `app_async!` reads.
    pub type Module<'a> = NetAsync;

    /// Its slot.
    pub type Slot = NetSlot;
}

/// An environment answering after a pending poll.
mod env_async {
    use std::task::Poll;

    use io_free::{
        app::{self, ServeAsync},
        buffer::HostBuffers,
        pump::Answer,
        vocab::Yields,
    };

    use crate::EnvGet;

    /// Names `TARGET` only.
    pub struct EnvAsync;

    impl app::Module<'_> for EnvAsync {
        type Vocab = EnvGet;
        type View = ();

        fn new((): ()) -> Self {
            Self
        }
    }

    impl<V: Yields<EnvGet>> ServeAsync<EnvGet, V> for EnvAsync {
        async fn serve<B: HostBuffers>(&mut self, name: String, answer: Answer<'_, V, B>) {
            let mut polled = false;

            let ready = std::future::poll_fn(|_| match polled {
                true => Poll::Ready(()),
                false => {
                    polled = true;
                    Poll::Pending
                }
            });

            ready.await;
            let value = (name == "TARGET").then(|| String::from("/run/target"));
            answer.reply(V::reply(value));
        }
    }

    /// The module `app_async!` reads.
    pub type Module<'a> = EnvAsync;

    /// Its slot.
    pub type Slot = EnvGet;
}

mod tokio_like {
    io_free::app_async! {
        net: crate::net_async;
        env: crate::env_async;
    }
}

use tokio_like::App;

/// Polls `future` to its end with a waker that does nothing: every module
/// here is ready at its second poll.
fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());

    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
    }
}

fn send<F: Future + Send>(future: F) -> F {
    future
}

async fn connect<V: Yields<NetConnect>>(io: Io<V>) -> Result<Handle, NetError> {
    let endpoint = NetEndpoint::Unix(String::from("/run/asked"));
    io.connect(endpoint, NetProfile(0)).await
}

async fn line<V: Yields<NetRead>>(io: Io<V>, handle: Handle) -> Result<Vec<u8>, NetError> {
    io.read_until(handle, |mut view| {
        let end = view.data().iter().position(|byte| *byte == b'\n')?;
        let line = view.data()[..end].to_vec();
        view.consume(end + 1);
        Some(line)
    })
    .await
}

/// The front's `EnvGet` reaches the environment module from inside the
/// boxed nested run, and its `NetOpen` the plain host.
#[test]
fn an_async_catalogue_runs_a_fronted_connect() {
    let mut app = App::new(&());
    app.modules.net.reads = VecDeque::from([b"HELLO\n".as_slice()]);

    let session = |io: Io<tokio_like::AppVocab>| async move {
        let handle = connect(io).await?;
        let greeting = line(io, handle).await?;
        io.close(handle).await?;
        Ok::<_, NetError>(greeting)
    };

    let greeting = block_on(send(app.run(session))).unwrap();

    assert_eq!(greeting, b"HELLO");
    assert_eq!(
        app.modules.net.seen,
        ["open /run/target", "read 1", "close 1"]
    );
}

/// A run dropped while its read waits marks the stream: the next is
/// refused unseen by the host, until a run closing it forgets it.
#[test]
fn a_dropped_run_marks_its_stream_until_closed() {
    let mut app = App::new(&());
    let handle = block_on(app.run(connect)).unwrap();

    {
        let mut run = pin!(app.run(|io| line(io, handle)));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(run.as_mut().poll(&mut cx).is_pending());
    }

    let err = block_on(app.run(|io| line(io, handle))).unwrap_err();
    let source = err.source().unwrap();
    assert_eq!(source.downcast_ref::<NetOutOfStep>(), Some(&NetOutOfStep));

    block_on(app.run(|io| io.close(handle))).unwrap();

    app.modules.net.reads = VecDeque::from([b"BACK\n".as_slice()]);
    let back = block_on(app.run(|io| line(io, handle))).unwrap();

    assert_eq!(back, b"BACK");
    assert_eq!(
        app.modules.net.seen,
        ["open /run/target", "close 1", "read 1"],
    );
}
