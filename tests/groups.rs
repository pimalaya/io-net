//! # Groups through layers
//!
//! Layers over vocabularies embedding a group: the group's own `forward`
//! passes its requests down from any vocabulary embedding it, one variant
//! holds the whole group, and `take` reaches into it.

use std::{
    future::Future,
    pin::{Pin, pin},
    time::Duration,
};

use io_free::{
    buffer::{Handle, ReadBuffer},
    io::Io,
    pump::{Pump, PumpState},
    vocab,
    vocab::Request,
};
use io_net::{
    NetAnswer, NetAsk, NetOutput, NetYield,
    connect::{NetEndpoint, NetProfile},
    net_group,
};

/// The host's clock, a request of this test alone.
pub enum Now {}

impl Request for Now {
    type Params = ();
    type Output<'a> = Duration;
}

vocab! {
    App, AppYield, AppOutput {
        Net(group net_group),
        Now(Now),
    }
}

vocab! {
    Bytes, BytesYield, BytesOutput {
        Net(group net_group),
    }
}

/// A layer over `App` answering the clock itself (a frozen one) and
/// passing the network group down with the group's own `forward`, `inner`
/// pinned by the caller.
async fn frozen<F: Future>(inner: Pin<&mut F>) -> F::Output {
    let mut pump = Pump::<App, _, _>::new(inner, ReadBuffer::new(4, 64));

    loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                answer,
            } => match ask {
                AppYield::Net(ask) => ask.forward(Io::<Bytes>::new(), answer).await,
                AppYield::Now(()) => answer.reply(AppOutput::Now(Duration::from_secs(42))),
            },
            PumpState::Complete(output) => break output,
        }
    }
}

#[test]
fn a_group_forwards_from_a_vocabulary_embedding_it() {
    let inner = async {
        let io = Io::<App>::new();
        let handle = io
            .connect(NetEndpoint::Unix("x".into()), NetProfile::default())
            .await
            .unwrap();
        io.write(handle, &[b"ping\n"]).await.unwrap();
        let line = io.read_until(handle, |mut view| {
            let data = view.data();
            let end = data.iter().position(|byte| *byte == b'\n')?;
            view.consume(end + 1);
            Some(data[..end].to_vec())
        });
        let line = line.await.unwrap();
        (line, io.r#yield::<Now, _, _>((), |now| now).await)
    };

    let inner = pin!(inner);
    let coroutine = pin!(frozen(inner));
    let mut pump = Pump::<Bytes, _, _>::new(coroutine, ReadBuffer::new(64, 64));
    let mut written = Vec::new();

    let output = loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                mut answer,
            } => match ask {
                BytesYield::Net(NetYield::Connect(_)) => {
                    answer.reply(BytesOutput::Net(NetOutput::Connect(Ok(Handle(1)))));
                }
                BytesYield::Net(NetYield::Write(params)) => {
                    written.extend(params.bytes);
                    answer.reply(BytesOutput::Net(NetOutput::Write(Ok(()))));
                }
                BytesYield::Net(NetYield::Read(params)) => {
                    answer.spare(params.handle).unwrap()[..5].copy_from_slice(b"pong\n");
                    answer.filled(params.handle, 5);
                }
                BytesYield::Net(_) => panic!("unexpected request"),
            },
            PumpState::Complete(output) => break output,
        }
    };

    assert_eq!(output, (b"pong".to_vec(), Duration::from_secs(42)));
    assert_eq!(written, b"ping\n");
}
