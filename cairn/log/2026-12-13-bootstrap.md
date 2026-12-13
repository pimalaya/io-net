---
cairn: log
change: bootstrap
landed: 2026-12-13
---

# Bootstrap

Carved out of io-free's net module (io-free 6888fc1, master), whose history holds this code's past. io-free's change the-core-knows-no-request (rulings of 2026-12-13) leaves the core naming no request: each domain becomes a crate of its own, `io-<id>`, and each host one more, `io-<id>-<host>`. This is the network domain.

The requests, their parameters, replies and errors came over unchanged in behaviour. What changed is the shape around them:

- paths: `io_free::net::*` became `io_net::*`, `connect`, `tls`, `datagram` and `wait` staying modules; `Handle` and `ReadView` stayed in io-free (`io_free::buffer`);
- the `Io` methods became the extension trait `NetAsk`, and the host-side `Answer` methods (`filled`, `received`, `streamed`, `woken`) the extension trait `NetAnswer`: io-free can no longer hold them as inherent methods;
- `NetFallible` gave way to io-free's `Fallible` (`type Error = NetError`), and `NetRead` implements io-free's `Lend`, through which the pump folds a peek into a read;
- the pump refuses with io-free's `Refused`; a network request turns it into `NetError::Failed` with `NetOutOfStep` or `NetTooManyStreams` as its source, as before;
- `io_free::slot::Net` became `NetSlot`, `io_free::io::WRITE_CHUNK` became `NET_WRITE_CHUNK`, and `NetYielding` names the future of a request whose reply is handed over as is;
- the forwarded close lost its own buffer removal: each level's pump forgets a closed stream as it hands the close out;
- `net_group!` answers io-free's group protocol, `(@embed $io, ...)`.

The network tests of io-free came over with the requests (tls, datagram, and the network cases of the others).

Capabilities recorded: streams, tls, push, layers.
