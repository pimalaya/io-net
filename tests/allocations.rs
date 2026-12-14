//! # Allocations
//!
//! What the network requests allocate, counted per thread by a global
//! allocator.
//!
//! No request but a write allocates, each chunk once at its final size, one
//! live at a time, an owned write handing its buffer over. A layer forwards
//! reads and datagrams without allocating, and a wait answered from unread
//! bytes allocates nothing.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    future::Future,
    net::SocketAddr,
    pin::{Pin, pin},
    time::Duration,
};

use io_free::{
    buffer::{Handle, HostBuffers, ReadBuffer, ReadBuffers},
    io::Io,
    pump::{Pump, PumpState},
    vocab,
};
use io_net::{
    NET_WRITE_CHUNK, NetAnswer, NetAsk, NetRead, NetWrite,
    datagram::NetSendTo,
    wait::{NetWait, NetWaitFor, NetWoken},
};

#[global_allocator]
static GLOBAL: Counting = Counting;

const H: Handle = Handle(0);

/// Counts the allocations, reallocations and live bytes of the current
/// thread.
struct Counting;

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCS.try_with(|n| n.set(n.get() + 1));
        grow(layout.size());
        // SAFETY: forwarded as is.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        shrink(layout.size());
        // SAFETY: forwarded as is.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let _ = REALLOCS.try_with(|n| n.set(n.get() + 1));
        shrink(layout.size());
        grow(size);
        // SAFETY: forwarded as is.
        unsafe { System.realloc(ptr, layout, size) }
    }
}

thread_local! {
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
    static REALLOCS: Cell<usize> = const { Cell::new(0) };
    static LIVE: Cell<usize> = const { Cell::new(0) };
    static PEAK: Cell<usize> = const { Cell::new(0) };
}

fn grow(size: usize) {
    let _ = LIVE.try_with(|live| {
        live.set(live.get() + size);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(live.get())));
    });
}

fn shrink(size: usize) {
    let _ = LIVE.try_with(|live| live.set(live.get().saturating_sub(size)));
}

/// What `f` did to the heap of this thread.
#[derive(Debug, PartialEq)]
struct Heap {
    allocs: usize,
    reallocs: usize,
    peak: usize,
}

fn count<T>(f: impl FnOnce() -> T) -> (T, Heap) {
    let (allocs, reallocs, live) = (ALLOCS.get(), REALLOCS.get(), LIVE.get());
    PEAK.set(live);
    let out = f();

    let heap = Heap {
        allocs: ALLOCS.get() - allocs,
        reallocs: REALLOCS.get() - reallocs,
        peak: PEAK.get() - live,
    };

    (out, heap)
}

vocab! {
    App, AppYield, AppOutput {
        Write(NetWrite),
    }
}

/// A write as the host received it.
struct Written {
    len: usize,
    capacity: usize,
    ptr: usize,
}

/// Answers every write, recording it, then drops its bytes.
fn host<F: Future>(coroutine: F, written: &mut Vec<Written>) -> F::Output {
    let coroutine = pin!(coroutine);
    let mut buffers = ReadBuffers::new(0, 0);
    let mut pump = Pump::<App, _, _>::new(coroutine, &mut buffers);

    loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                answer,
            } => {
                let AppYield::Write(params) = ask;

                written.push(Written {
                    len: params.bytes.len(),
                    capacity: params.bytes.capacity(),
                    ptr: params.bytes.as_ptr() as usize,
                });

                drop(params);
                answer.reply(AppOutput::Write(Ok(())));
            }
            PumpState::Complete(output) => break output,
        }
    }
}

/// However the bytes are split into pieces, each chunk is allocated once at
/// its final size, and only one chunk is live at a time.
#[test]
fn a_write_allocates_each_chunk_once() {
    let io = Io::<App>::new();
    let message = vec![b'x'; 16 * NET_WRITE_CHUNK + 5];
    let mut chunks = vec![NET_WRITE_CHUNK; 16];
    chunks.push(5);

    let mut outcomes = Vec::new();
    let mut expected = Vec::new();

    for pieces in [1, 2, 3, 7, 1000] {
        let step = message.len().div_ceil(pieces);
        let slices: Vec<&[u8]> = message.chunks(step).collect();
        let mut written = Vec::with_capacity(32);

        let (out, heap) = count(|| host(io.write(H, &slices), &mut written));
        out.unwrap();

        let lens: Vec<usize> = written.iter().map(|w| w.len).collect();
        assert_eq!(lens, chunks, "{pieces} pieces");

        let oversized = written.iter().filter(|w| w.capacity != w.len).count();
        outcomes.push((pieces, heap, oversized));

        let heap = Heap {
            allocs: 17,
            reallocs: 0,
            peak: NET_WRITE_CHUNK,
        };

        expected.push((pieces, heap, 0));
    }

    assert_eq!(outcomes, expected);
}

/// A buffer of at most one chunk reaches the host as it is, a larger one
/// in chunks.
#[test]
fn an_owned_write_hands_its_buffer_over() {
    let io = Io::<App>::new();

    for len in [0, 6, NET_WRITE_CHUNK] {
        let bytes = vec![b'x'; len];
        let ptr = bytes.as_ptr() as usize;
        let mut written = Vec::with_capacity(4);

        let (out, heap) = count(|| host(io.write_owned(H, bytes), &mut written));
        out.unwrap();

        assert_eq!(heap.allocs + heap.reallocs, 0, "{len} bytes");

        match written.as_slice() {
            [] => assert_eq!(len, 0),
            [w] => assert_eq!((w.len, w.ptr), (len, ptr), "{len} bytes"),
            _ => panic!("{len} bytes written in {} requests", written.len()),
        }
    }

    let bytes = vec![b'x'; 2 * NET_WRITE_CHUNK + 1];
    let mut written = Vec::with_capacity(4);

    let (out, heap) = count(|| host(io.write_owned(H, bytes), &mut written));
    out.unwrap();

    let lens: Vec<usize> = written.iter().map(|w| w.len).collect();
    assert_eq!(lens, [NET_WRITE_CHUNK, NET_WRITE_CHUNK, 1]);
    assert_eq!((heap.allocs, heap.reallocs), (3, 0));
}

vocab! {
    Every, EveryYield, EveryOutput {
        Read(NetRead),
        Write(NetWrite),
    }
}

/// Answers every read with one byte, every other request at once, and
/// counts the writes.
fn answer_every<F: Future, B: HostBuffers>(
    coroutine: F,
    buffers: B,
    writes: &mut usize,
) -> F::Output {
    let coroutine = pin!(coroutine);
    let mut pump = Pump::<Every, _, _>::new(coroutine, buffers);

    loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                mut answer,
            } => match ask {
                EveryYield::Read(params) => {
                    answer.spare(params.handle).unwrap()[0] = b'x';
                    answer.filled(params.handle, 1);
                }
                EveryYield::Write(_) => {
                    *writes += 1;
                    answer.reply(EveryOutput::Write(Ok(())));
                }
            },
            PumpState::Complete(output) => break output,
        }
    }
}

/// A layer passing every request of `inner` down untouched, its reads
/// copied into `buffer`.
async fn relay<F: Future>(io: Io<Every>, inner: Pin<&mut F>, buffer: &mut ReadBuffer) -> F::Output {
    let mut pump = Pump::<Every, _, _>::new(inner, buffer);

    loop {
        match pump.resume() {
            PumpState::Yielded {
                request: ask,
                answer,
            } => {
                ask.forward(io, answer).await;
            }
            PumpState::Complete(output) => break output,
        }
    }
}

/// `n` rounds of every request but a write, then `writes` writes of a few
/// bytes.
async fn rounds(io: Io<Every>, n: usize, writes: usize) {
    for _ in 0..n {
        io.peek(H, |_| ()).await;
        io.read(H, |mut view| view.consume(1)).await.unwrap();
        let timeout = Duration::from_secs(1);
        io.read_timeout(H, timeout, |mut view| view.consume(1))
            .await
            .unwrap();
        io.read_until(H, |mut view| {
            view.consume(1);
            Some(())
        })
        .await
        .unwrap();
    }

    for _ in 0..writes {
        io.write(H, &[b"a few ", b"bytes"]).await.unwrap();
    }
}

/// The driver, the pump and the host's buffers allocate nothing per
/// request, once the buffers exist: reads and peeks cost
/// no allocation, a write one, its chunk.
#[test]
fn no_request_but_a_write_allocates() {
    let io = Io::<Every>::new();
    let mut buffer = ReadBuffer::new(64, 64);
    let mut buffers = ReadBuffers::new(64, 64);
    let mut writes = 0;
    answer_every(rounds(io, 1, 0), &mut buffers, &mut writes);

    let ((), heap) = count(|| answer_every(rounds(io, 1000, 0), &mut buffer, &mut writes));
    assert_eq!((heap.allocs, heap.reallocs), (0, 0), "{heap:?}");

    let ((), heap) = count(|| answer_every(rounds(io, 1000, 0), &mut buffers, &mut writes));
    assert_eq!((heap.allocs, heap.reallocs), (0, 0), "{heap:?}");

    let ((), heap) = count(|| answer_every(rounds(io, 0, 1000), &mut buffer, &mut writes));
    assert_eq!((heap.allocs, heap.reallocs), (1000, 0), "{heap:?}");
    assert_eq!(writes, 1000);
}

/// A layer copies what it reads below into its own buffer and hands a
/// write's chunk down as it is: forwarding allocates nothing of its own.
#[test]
fn a_layer_forwards_without_allocating() {
    let io = Io::<Every>::new();
    let mut below = ReadBuffer::new(64, 64);
    let mut buffer = ReadBuffer::new(64, 64);
    let mut writes = 0;

    let ((), heap) = count(|| {
        let inner = pin!(rounds(io, 1000, 0));
        answer_every(relay(io, inner, &mut buffer), &mut below, &mut writes)
    });
    assert_eq!((heap.allocs, heap.reallocs), (0, 0), "{heap:?}");

    let ((), heap) = count(|| {
        let inner = pin!(rounds(io, 0, 1000));
        answer_every(relay(io, inner, &mut buffer), &mut below, &mut writes)
    });
    assert_eq!((heap.allocs, heap.reallocs), (1000, 0), "{heap:?}");
    assert_eq!(writes, 1000);
}
vocab! {
    Push, PushYield, PushOutput {
        SendTo(NetSendTo),
        Wait(NetWait),
    }
}

/// Echoes `n` datagrams, its send buffer handed back each time.
async fn echo_datagrams(io: Io<Push>, n: usize) {
    let peer = SocketAddr::from(([192, 0, 2, 1], 3478));
    let mut buf = Vec::with_capacity(64);

    for _ in 0..n {
        let wake = io.wait(NetWaitFor::one(H, None), |wake| match wake.woken {
            NetWoken::Datagram { view, .. } => view.data().len(),
            _ => 0,
        });
        let len = wake.await.unwrap();
        buf.resize(len, b'y');
        buf = io.send_to(H, peer, buf).await.unwrap();
    }
}

/// Answers every wait with a datagram of 20 bytes and every send with its
/// buffer emptied; gives the sends.
fn answer_datagrams(
    coroutine: Pin<&mut dyn Future<Output = ()>>,
    buffer: &mut ReadBuffer,
) -> usize {
    let peer = SocketAddr::from(([192, 0, 2, 1], 3478));
    let mut pump = Pump::<Push, _, _>::new(coroutine, buffer);
    let mut sent = 0;

    while let PumpState::Yielded {
        request: ask,
        mut answer,
    } = pump.resume()
    {
        match ask {
            PushYield::Wait(_) => {
                answer.spare(H).unwrap()[..20].fill(b'x');
                answer.received(H, peer, 20, Duration::ZERO);
            }
            PushYield::SendTo(params) => {
                sent += 1;
                let mut data = params.datagram;
                data.clear();
                answer.reply(PushOutput::SendTo(Ok(data)));
            }
        }
    }

    sent
}

/// A push coroutine answering a thousand datagrams allocates nothing per
/// datagram once its buffers exist, directly or through a layer: its send
/// buffer is handed back each time, and a layer copies each datagram into
/// its own buffer.
#[test]
fn a_datagram_allocates_nothing() {
    let io = Io::<Push>::new();
    let mut below = ReadBuffer::new(64, 64);
    let mut above = ReadBuffer::new(64, 64);

    let (sent, heap) = count(|| answer_datagrams(pin!(echo_datagrams(io, 1000)), &mut below));
    assert_eq!(sent, 1000);
    assert_eq!((heap.allocs, heap.reallocs), (1, 0), "the send buffer only");

    let (sent, heap) = count(|| {
        let inner = pin!(echo_datagrams(io, 1000));

        let layer = pin!(async {
            let mut pump = Pump::<Push, _, _>::new(inner, &mut above);

            while let PumpState::Yielded {
                request: ask,
                answer,
            } = pump.resume()
            {
                ask.forward(io, answer).await;
            }
        });

        answer_datagrams(layer, &mut below)
    });
    assert_eq!(sent, 1000);
    assert_eq!((heap.allocs, heap.reallocs), (1, 0), "the send buffer only");
}

/// A wait the pump answers from a stream's unread bytes allocates nothing.
#[test]
fn a_wait_on_unread_bytes_allocates_nothing() {
    let io = Io::<Push>::new();
    let mut buffer = ReadBuffer::new(4096, 4096);
    let n = buffer.spare(H).unwrap().len();
    buffer.filled(H, n);

    let ((), heap) = count(|| {
        let coroutine = pin!(async move {
            for _ in 0..n {
                let wait = io.wait(NetWaitFor::one(H, None), |wake| {
                    if let NetWoken::Bytes { mut view, .. } = wake.woken {
                        view.consume(1);
                    }
                });

                wait.await.unwrap();
            }
        });

        let mut pump = Pump::<Push, _, _>::new(coroutine, &mut buffer);
        assert!(
            matches!(pump.resume(), PumpState::Complete(_)),
            "a wait reached the host"
        );
    });

    assert_eq!((heap.allocs, heap.reallocs), (0, 0), "{heap:?}");
}
