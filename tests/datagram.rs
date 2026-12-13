//! # Datagrams and waits
//!
//! Datagram sockets and the wait: a datagram is seen whole and alone, a
//! stream's bytes stay until consumed and end the next wait at once, a
//! request kept unanswered is answered later and once, a wait crosses
//! relaying layers, and a pump runs a future it only knows as `dyn Future`.

use std::{
    future::Future,
    net::SocketAddr,
    pin::{Pin, pin},
    time::Duration,
};

use io_free::{
    buffer::{Handle, HostBuffers, ReadBuffer, ReadBufferFull, ReadBuffers},
    forward::{Forward, owned},
    io::Io,
    pump::{Answer, Pump, PumpState},
    vocab,
    vocab::{Request, Yields},
};
use io_net::{NetAnswer, NetAsk, NetError, NetRead, datagram::*, wait::*};

/// The host's clock, a request of this test alone.
pub enum Now {}

impl Request for Now {
    type Params = ();
    type Output<'a> = Duration;
}

/// Asked again one level down, its reply going up as is.
impl Forward for Now {
    fn forward<V, W, B>(io: Io<V>, ask: (), answer: Answer<'_, W, B>) -> impl Future<Output = ()>
    where
        V: Yields<Self>,
        W: Yields<Self>,
        B: HostBuffers,
    {
        owned::<Self, _, _, _, _>(io, ask, answer)
    }
}

vocab! {
    Dg, DgYield, DgOutput {
        Bind(NetBind),
        SendTo(NetSendTo),
        Wait(NetWait),
        Now(Now),
    }
}

const IO: Io<Dg> = Io::new();
const H: Handle = Handle(3);
const T: Duration = Duration::from_millis(7);

fn peer() -> SocketAddr {
    "192.0.2.9:3478".parse().unwrap()
}

/// What a coroutine saw of a wake, owned.
#[derive(Debug, PartialEq)]
enum Seen {
    Datagram(Vec<u8>),
    Bytes(Vec<u8>),
    Deadline,
    Notified,
}

/// Waits once on `handles`, consuming `take` bytes of what came.
async fn wait_on(handles: NetHandles, take: usize) -> Result<(Option<Duration>, Seen), NetError> {
    let wait = NetWaitFor {
        handles,
        deadline: Some(T),
        filter: NetFilter::ANY,
    };

    IO.wait(wait, |wake| {
        let seen = match wake.woken {
            NetWoken::Datagram { mut view, from, .. } => {
                assert_eq!(from, peer());
                let seen = Seen::Datagram(view.data().to_vec());
                view.consume(take);
                seen
            }
            NetWoken::Bytes { mut view, .. } => {
                let seen = Seen::Bytes(view.data().to_vec());
                view.consume(take);
                seen
            }
            NetWoken::Deadline => Seen::Deadline,
            NetWoken::Notified => Seen::Notified,
        };

        (wake.now, seen)
    })
    .await
}

/// Waits once on `H`, consuming `take` bytes of what came.
async fn wait_once(take: usize) -> Result<(Option<Duration>, Seen), NetError> {
    wait_on(NetHandles::one(H), take).await
}

/// Answers the kept wait with `bytes` on `handle`, as a datagram or on a
/// stream.
fn fill_on<F: Future + ?Sized, B: HostBuffers>(
    pump: &mut Pump<'_, Dg, F, B>,
    handle: Handle,
    bytes: &[u8],
    datagram: bool,
) {
    let mut answer = pump.answer().expect("a wait unanswered");
    let spare = answer.spare(handle).unwrap();
    spare[..bytes.len()].copy_from_slice(bytes);

    match datagram {
        true => answer.received(handle, peer(), bytes.len(), T),
        false => answer.streamed(handle, bytes.len(), T),
    }
}

fn fill<F: Future + ?Sized, B: HostBuffers>(
    pump: &mut Pump<'_, Dg, F, B>,
    bytes: &[u8],
    datagram: bool,
) {
    fill_on(pump, H, bytes, datagram)
}

/// Takes the next request, keeping its answer for later.
fn next_wait<F: Future + ?Sized, B: HostBuffers>(pump: &mut Pump<'_, Dg, F, B>) -> NetWaitFor {
    let PumpState::Yielded {
        request: ask,
        answer,
    } = pump.resume()
    else {
        panic!("a wait");
    };
    drop(answer);

    match <Dg as Yields<NetWait>>::take(ask) {
        Ok(wait) => wait,
        Err(_) => panic!("not a wait"),
    }
}

#[test]
fn a_datagram_left_half_read_is_dropped_whole() {
    let coroutine = pin!(async { (wait_once(2).await, wait_once(9).await) });
    let mut pump = Pump::<Dg, _, _>::new(coroutine, ReadBuffer::new(64, 64));

    for datagram in [&b"abcd"[..], b"xy"] {
        let wait = next_wait(&mut pump);
        assert_eq!(wait.handles.as_slice(), [H]);
        fill(&mut pump, datagram, true);
    }

    let PumpState::Complete(output) = pump.resume() else {
        panic!("coroutine still running");
    };
    let (first, second) = output;
    let datagram = |bytes: &[u8]| (Some(T), Seen::Datagram(bytes.to_vec()));
    assert_eq!(first.unwrap(), datagram(b"abcd"));
    assert_eq!(second.unwrap(), datagram(b"xy"));
    assert!(pump.buffers().is_empty());
}

/// Bytes a wake left unread end the next wait at once, without the host
/// and so without its clock; once consumed, the wait reaches the host.
#[test]
fn unread_bytes_of_a_stream_end_the_next_wait_unseen_by_the_host() {
    let coroutine = pin!(async {
        let first = wait_once(2).await;
        let second = wait_once(1).await;
        let third = wait_once(9).await;
        let fourth = wait_once(9).await;
        (first, second, third, fourth)
    });
    let mut pump = Pump::<Dg, _, _>::new(coroutine, ReadBuffer::new(64, 64));

    next_wait(&mut pump);
    fill(&mut pump, b"abcd", false);
    next_wait(&mut pump);
    fill(&mut pump, b"xy", false);

    let PumpState::Complete(output) = pump.resume() else {
        panic!("two waits reached the host");
    };
    let (first, second, third, fourth) = output;
    assert_eq!(first.unwrap(), (Some(T), Seen::Bytes(b"abcd".to_vec())));
    assert_eq!(second.unwrap(), (None, Seen::Bytes(b"cd".to_vec())));
    assert_eq!(third.unwrap(), (None, Seen::Bytes(b"d".to_vec())));
    assert_eq!(fourth.unwrap(), (Some(T), Seen::Bytes(b"xy".to_vec())));
}

/// The first watched handle holding unread bytes ends the wait, in the
/// order of the handles; handles not watched are left alone.
#[test]
fn a_wait_takes_the_first_watched_handle_holding_bytes() {
    let (a, b, c) = (Handle(1), Handle(2), Handle(3));
    let mut handles = NetHandles::one(a);
    handles.push(b);
    handles.push(a);
    assert_eq!(handles.as_slice(), [a, b]);

    let mut buffers = ReadBuffers::new(16, 16);

    for (handle, bytes) in [(c, &b"cc"[..]), (b, b"bb")] {
        buffers.spare(handle).unwrap()[..2].copy_from_slice(bytes);
        buffers.filled(handle, 2);
    }

    let coroutine = pin!(wait_on(handles, 2));
    let mut pump = Pump::<Dg, _, _>::new(coroutine, &mut buffers);
    let PumpState::Complete(output) = pump.resume() else {
        panic!("the wait reached the host");
    };
    assert_eq!(output.unwrap(), (None, Seen::Bytes(b"bb".to_vec())));
    assert_eq!(pump.buffers().view(c).data(), b"cc");
}

/// Neither the end of a stream nor an empty datagram ends a wait at once:
/// they hold no byte, and the host answers the wait.
#[test]
fn an_ended_stream_and_an_empty_datagram_reach_the_host() {
    let coroutine = pin!(async { (wait_once(0).await, wait_once(0).await) });
    let mut pump = Pump::<Dg, _, _>::new(coroutine, ReadBuffer::new(8, 8));

    next_wait(&mut pump);
    fill(&mut pump, b"", true);
    next_wait(&mut pump);
    fill(&mut pump, b"", false);

    let PumpState::Complete(output) = pump.resume() else {
        panic!("coroutine still running");
    };
    let (datagram, end) = output;
    assert_eq!(datagram.unwrap(), (Some(T), Seen::Datagram(Vec::new())));
    assert_eq!(end.unwrap(), (Some(T), Seen::Bytes(Vec::new())));

    let coroutine = pin!(wait_once(0));
    let mut buffer = ReadBuffer::new(8, 8);
    buffer.filled(H, 0);
    let mut pump = Pump::<Dg, _, _>::new(coroutine, &mut buffer);
    next_wait(&mut pump);
}

#[test]
fn a_kept_request_is_answered_once() {
    let coroutine = pin!(wait_once(0));
    let mut pump = Pump::<Dg, _, _>::new(coroutine, ReadBuffer::new(8, 8));
    assert!(pump.answer().is_none(), "nothing asked yet");

    let PumpState::Yielded { request: _, answer } = pump.resume() else {
        panic!("a wait");
    };
    drop(answer);

    let answer = pump.answer().expect("still unanswered");
    let wake = NetWake {
        now: Some(T),
        woken: NetWoken::Notified,
    };
    answer.reply(DgOutput::Wait(Ok(wake)));
    assert!(pump.answer().is_none(), "answered");

    let PumpState::Complete(output) = pump.resume() else {
        panic!("coroutine still running");
    };
    assert_eq!(output.unwrap(), (Some(T), Seen::Notified));
    assert!(pump.answer().is_none(), "completed");
}

#[test]
#[should_panic = "resumed without a reply"]
fn a_kept_request_never_answered_still_panics() {
    let coroutine = pin!(wait_once(0));
    let mut pump = Pump::<Dg, _, _>::new(coroutine, ReadBuffer::new(8, 8));
    let PumpState::Yielded { request: _, answer } = pump.resume() else {
        panic!("a wait");
    };
    drop(answer);
    let _ = pump.answer();
    let _ = pump.resume();
}

#[test]
fn a_send_hands_its_buffer_back_and_take_sorts_requests() {
    let coroutine = pin!(async {
        let bound = IO.bind("0.0.0.0:0".parse().unwrap()).await?;
        let buf = IO.send_to(bound.handle, peer(), b"ping".to_vec()).await?;
        Ok::<_, NetError>((bound, buf.capacity()))
    });
    let mut pump = Pump::<Dg, _, _>::new(coroutine, ReadBuffer::new(8, 8));

    let output = loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                answer,
            } => {
                let ask = match <Dg as Yields<NetBind>>::take(ask) {
                    Ok(_) => {
                        let bound = NetBindData {
                            handle: H,
                            local: "10.0.0.1:4000".parse().unwrap(),
                        };
                        answer.reply(DgOutput::Bind(Ok(bound)));
                        continue;
                    }
                    Err(ask) => ask,
                };

                match <Dg as Yields<NetSendTo>>::take(ask) {
                    Ok(params) => {
                        assert_eq!(params.handle, H);
                        assert_eq!(params.peer, peer());
                        assert_eq!(params.datagram, b"ping");
                        let mut data = params.datagram;
                        data.clear();
                        answer.reply(DgOutput::SendTo(Ok(data)));
                    }
                    Err(_) => panic!("only a bind and a send"),
                }
            }
            PumpState::Complete(output) => break output,
        }
    };

    let (bound, capacity) = output.unwrap();
    assert_eq!(bound.handle, H);
    assert_eq!(bound.local.port(), 4000);
    assert_eq!(capacity, 4);
}

#[test]
fn filters_take_by_peer_first_byte_and_bytes() {
    let txid = [9u8; NET_FILTER_BYTES];
    let stun = NetFilter::ANY.first(0, 3).bytes_at(8, &txid);
    let mut datagram = vec![0u8; 20];
    datagram[8..].copy_from_slice(&txid);

    assert!(NetFilter::ANY.is_any());
    assert!(NetFilter::ANY.matches(peer(), b""));
    assert!(stun.matches(peer(), &datagram));
    assert!(stun.from(peer()).matches(peer(), &datagram));
    assert!(
        !stun
            .from("192.0.2.1:1".parse().unwrap())
            .matches(peer(), &datagram)
    );
    assert!(!stun.matches(peer(), &datagram[..19]));
    datagram[0] = 0x80;
    assert!(!stun.matches(peer(), &datagram));
    assert!(!stun.matches(peer(), b""));
}

/// An IPv6 peer is matched by address and port: its flow label changes
/// from one datagram to the next.
#[test]
fn a_filter_ignores_the_flow_label() {
    let peer: SocketAddr = "[2001:db8::1]:3478".parse().unwrap();
    let mut labelled = peer;

    if let SocketAddr::V6(v6) = &mut labelled {
        v6.set_flowinfo(0x12345);
    }

    assert!(NetFilter::ANY.from(peer).matches(labelled, b"x"));
}

#[test]
#[should_panic = "filter bytes too long"]
fn filter_bytes_past_the_limit_panic() {
    let _ = NetFilter::ANY.bytes_at(0, &[0; NET_FILTER_BYTES + 1]);
}

#[test]
#[should_panic = "too many handles in a wait"]
fn handles_past_the_limit_panic() {
    let mut handles = NetHandles::none();

    for n in 0..=NET_WAIT_HANDLES as u32 {
        handles.push(Handle(n));
    }
}

/// A layer passing every request down, over a buffer lent by its caller.
async fn relay<F: Future, B: HostBuffers>(inner: Pin<&mut F>, buffer: B) -> F::Output {
    let mut pump = Pump::<Dg, _, _>::new(inner, buffer);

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

#[test]
fn a_wait_crosses_two_layers() {
    let mut mid = ReadBuffers::new(16, 16);
    let mut top = ReadBuffers::new(16, 16);
    let (datagram, deadline) = {
        let inner = pin!(async {
            let datagram = wait_once(1).await;
            let deadline = wait_once(0).await;
            (datagram, deadline)
        });
        let middle = pin!(relay(inner, &mut top));
        let outer = pin!(relay(middle, &mut mid));
        let mut pump = Pump::<Dg, _, _>::new(outer, ReadBuffer::new(16, 16));

        next_wait(&mut pump);
        fill(&mut pump, b"hello", true);

        let PumpState::Yielded {
            request: ask,
            answer,
        } = pump.resume()
        else {
            panic!("a wait");
        };
        assert!(matches!(ask, DgYield::Wait(_)));
        let woken = NetWoken::Deadline;
        answer.reply(DgOutput::Wait(Ok(NetWake {
            now: Some(T),
            woken,
        })));

        let PumpState::Complete(output) = pump.resume() else {
            panic!("coroutine still running");
        };
        output
    };
    let hello = (Some(T), Seen::Datagram(b"hello".to_vec()));
    assert_eq!(datagram.unwrap(), hello);
    assert_eq!(deadline.unwrap(), (Some(T), Seen::Deadline));
    assert!(mid.view(H).data().is_empty() && top.view(H).data().is_empty());
}

/// A layer whose buffer takes four bytes moves a stream's bytes up four at
/// a time: the bytes left below end the next forwarded wait there, and the
/// host sees one wait only.
#[test]
fn bytes_left_below_a_layer_never_reach_the_host() {
    let mut layer = ReadBuffer::new(4, 4);
    let inner = pin!(async {
        let first = wait_once(9).await;
        let second = wait_once(9).await;
        let third = wait_once(9).await;
        (first, second, third)
    });
    let outer = pin!(relay(inner, &mut layer));
    let mut pump = Pump::<Dg, _, _>::new(outer, ReadBuffer::new(16, 16));

    next_wait(&mut pump);
    fill(&mut pump, b"abcdefghij", false);

    let PumpState::Complete(output) = pump.resume() else {
        panic!("a second wait reached the host");
    };
    let (first, second, third) = output;
    assert_eq!(first.unwrap(), (Some(T), Seen::Bytes(b"abcd".to_vec())));
    assert_eq!(second.unwrap(), (None, Seen::Bytes(b"efgh".to_vec())));
    assert_eq!(third.unwrap(), (None, Seen::Bytes(b"ij".to_vec())));
}

/// A datagram larger than a layer's buffer fails the inner wait with
/// `BufferFull` and is dropped whole, never cut: the next one comes alone.
#[test]
fn a_datagram_too_large_for_a_layer_is_dropped_whole() {
    let mut layer = ReadBuffer::new(2, 4);
    let inner = pin!(async { (wait_once(0).await, wait_once(0).await) });
    let outer = pin!(relay(inner, &mut layer));
    let mut pump = Pump::<Dg, _, _>::new(outer, ReadBuffer::new(16, 16));

    next_wait(&mut pump);
    fill(&mut pump, b"too large", true);
    next_wait(&mut pump);
    fill(&mut pump, b"fits", true);

    let PumpState::Complete(output) = pump.resume() else {
        panic!("coroutine still running");
    };
    let (large, fits) = output;
    assert!(matches!(
        large,
        Err(NetError::BufferFull(ReadBufferFull(_)))
    ));
    assert_eq!(fits.unwrap(), (Some(T), Seen::Datagram(b"fits".to_vec())));
    assert!(pump.buffers().is_empty());
}

#[test]
fn a_pump_runs_a_dyn_future() {
    let mut boxed: Pin<Box<dyn Future<Output = Result<Duration, NetError>>>> =
        Box::pin(async { Ok(IO.r#yield::<Now, _, _>((), |now| now).await) });
    let mut pump = Pump::<Dg, _, _>::new(boxed.as_mut(), ReadBuffer::new(8, 8));

    let PumpState::Yielded {
        request: ask,
        answer,
    } = pump.resume()
    else {
        panic!("a clock request");
    };
    assert!(matches!(ask, DgYield::Now(())));
    answer.reply(DgOutput::Now(T));

    let PumpState::Complete(output) = pump.resume() else {
        panic!("coroutine still running");
    };
    assert_eq!(output.unwrap(), T);
}

vocab! {
    Grouped, GroupedYield, GroupedOutput {
        Net(group io_net::net_group),
    }
}

/// A vocabulary embedding the net group, datagram requests included: its
/// waits are answered from unread bytes too, and `take` reaches into the
/// group.
#[test]
fn a_grouped_wait_takes_unread_bytes() {
    let io = Io::<Grouped>::new();
    let coroutine = pin!(io.wait(NetWaitFor::one(H, None), |wake| {
        let NetWoken::Bytes { mut view, .. } = wake.woken else {
            panic!("not bytes");
        };

        let bytes = view.data().to_vec();
        view.consume(bytes.len());
        (wake.now, bytes)
    }));
    let mut buffer = ReadBuffer::new(8, 8);
    buffer.spare(H).unwrap()[..2].copy_from_slice(b"ok");
    buffer.filled(H, 2);
    let mut pump = Pump::<Grouped, _, _>::new(coroutine, &mut buffer);

    let PumpState::Complete(output) = pump.resume() else {
        panic!("the wait reached the host");
    };
    assert_eq!(output.unwrap(), (None, b"ok".to_vec()));

    let ask = <Grouped as Yields<NetWait>>::wrap(NetWaitFor::one(H, None));
    let ask = <Grouped as Yields<NetRead>>::take(ask).expect_err("not a read");
    assert!(<Grouped as Yields<NetWait>>::take(ask).is_ok());
}
