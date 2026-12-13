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
    vocab::{Request, Yields},
};
use io_net::{
    NetAnswer, NetAsk, NetClose, NetOutput, NetRead, NetYield,
    connect::{NetConnect, NetEndpoint, NetProfile},
};

/// The host's clock, a request of this test alone.
pub enum Now {}

impl Request for Now {
    type Params = ();
    type Output<'a> = Duration;
}

vocab! {
    App, AppYield, AppOutput {
        Net(group io_net::net_group),
        Now(Now),
    }
}

vocab! {
    Bytes, BytesYield, BytesOutput {
        Net(group io_net::net_group),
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

/// A request answered by a count, a request of this test alone.
pub enum Count {}

impl Request for Count {
    type Params = ();
    type Output<'a> = u32;
}

vocab! {
    Grouped, GroupedYield, GroupedOutput {
        Net(group io_net::net_group),
        Count(Count),
    }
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

/// `take` reaches into the group's variant, and gives the sum back whole
/// for any other request.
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
