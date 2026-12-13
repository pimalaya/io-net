//! # Hello
//!
//! A coroutine saying hello and reading the reply line, run on an
//! application whose net module answers from canned bytes. README.md shows
//! this file as is.

use io_free::{app, buffer::Handle, io::Io, run::Run, vocab::Yields};
use io_net::{NetAsk, NetError, NetRead, NetWrite};

/// The protocol: no socket, no runtime, only requests.
async fn hello<V>(io: Io<V>, stream: Handle) -> Result<String, NetError>
where
    V: Yields<NetWrite> + Yields<NetRead>,
{
    io.write(stream, &[b"HELLO\r\n"]).await?;

    io.read_until(stream, |mut view| {
        let end = view.data().windows(2).position(|crlf| crlf == b"\r\n")?;
        let line = String::from_utf8_lossy(&view.data()[..end]).into_owned();
        view.consume(end + 2);
        Some(line)
    })
    .await
}

/// The net module: canned bytes here, a `TcpStream` (io-net-std) or a tokio
/// socket elsewhere.
mod canned {
    use std::io::Read;

    use io_free::{
        app::{self, Serve},
        buffer::HostBuffers,
        pump::Answer,
        vocab::Yields,
    };
    use io_net::{Net, NetAnswer, NetRead, NetSlot, NetWrite, NetYield};

    pub struct Canned(&'static [u8]);

    impl app::Module<'_> for Canned {
        type Vocab = Net;
        type View = ();

        fn new((): ()) -> Self {
            Self(b"WORLD\r\n")
        }
    }

    impl<V: Yields<NetRead> + Yields<NetWrite>> Serve<Net, V> for Canned {
        fn serve<B: HostBuffers>(&mut self, ask: NetYield, mut answer: Answer<'_, V, B>) {
            match ask {
                NetYield::Write(params) => {
                    print!("> {}", String::from_utf8_lossy(&params.bytes));
                    answer.reply(<V as Yields<NetWrite>>::reply(Ok(())));
                }
                NetYield::Read(params) => {
                    let n = self.0.read(answer.spare(params.handle).unwrap()).unwrap();
                    answer.filled(params.handle, n);
                }
                _ => unimplemented!(),
            }
        }
    }

    pub type Module<'a> = Canned;
    pub type Slot = NetSlot;
}

app! {
    net: canned;
}

fn main() {
    let mut app = App::new(&());
    let reply = app.run(|io| hello(io, Handle(0)));
    println!("< {}", reply.unwrap());
}
