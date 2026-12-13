---
cairn: spec
capability: streams
status: current
---

# Streams

The stream requests of io-net, how a coroutine asks them and how they fail. A host performs them (io-net-std), a layer answers them as a coroutine (io-socks, io-http); io-free knows none of them.

### Requirement: Requests live at the root or in the module of their target

Each request SHALL live at the crate root (read, write, close, with `NetError`, the `Net` group and `NetSlot`) or in the module of its target: `connect`, `tls`, `datagram` and `wait`. A coroutine SHALL ask them through `NetAsk`, implemented for every `io_free::io::Io`, and a host SHALL answer reads and waits through `NetAnswer`, implemented for every `io_free::pump::Answer`. Every request SHALL route to `NetSlot`, so one module owns every handle, streams and datagram sockets in one table. No module SHALL re-export another's items.

#### Scenario: A wait imported
- GIVEN a coroutine asking a wait
- WHEN it imports the request
- THEN it names `io_net::wait::NetWait`, and `wait` comes with `io_net::NetAsk` in scope

### Requirement: A request names what it asks

A request asking more than one value SHALL ask a struct named after it with the `Params` suffix, one public field per value, never a tuple; a reply carrying more than one value besides its error SHALL carry a struct named after its request with the `Data` suffix. A host SHALL read the fields by name.

#### Scenario: A read answered
- GIVEN a host answering `AppYield::Read(params)`
- WHEN it fills the stream's buffer
- THEN it names the stream `params.handle` and the timeout `params.timeout`

#### Scenario: A bind answered
- GIVEN a host binding a datagram socket
- WHEN it replies
- THEN it answers a `NetBindData` naming the socket's `handle` and its `local` address


### Requirement: Network requests fail without ending the coroutine

Every network reply SHALL be a `Result` over `NetError`, each request implementing `io_free::vocab::Fallible` with it. The host SHALL be able to answer any network request with an error (`Answer::fail`) instead of dropping the pump, and the coroutine SHALL receive it at the request it asked. A `Failed` error SHALL keep the host's error whole as its source. The end of a stream SHALL NOT be an error for a plain read; `NetAsk::read_until` SHALL fail with `Eof` when the stream ends before its closure completed.

#### Scenario: A read failing mid-command
- GIVEN a coroutine awaiting a read
- WHEN the host answers it with a failed I/O error
- THEN the coroutine gets `NetError::Failed`, whose source downcasts to the host's error

#### Scenario: A read interrupted
- GIVEN a coroutine awaiting a read with bytes left unread in the buffer
- WHEN the host answers it `Interrupted`
- THEN the coroutine gets the error and the buffer keeps every unread byte

#### Scenario: A read timing out
- GIVEN a coroutine reading with a timeout
- WHEN the host sees the timeout pass
- THEN it answers `TimedOut`, having received the timeout with the request

### Requirement: A refused request reads as a lost connection

A stream request the pump refuses (`io_free::pump::Refused`) SHALL fail with `NetError::Failed`, its source `NetOutOfStep` for a stream out of step and `NetTooManyStreams` past the streams one run tracks, unseen by the host. The session SHALL close the stream and open a new one. `NetConnect`, `NetOpen`, `NetBind` and `NetClose` SHALL never be refused: a new stream is in step, and closing one is how a session recovers.

#### Scenario: A stream out of step
- GIVEN a run dropped mid-command on a stream
- WHEN the next run reads that stream
- THEN the read fails with `NetError::Failed` whose source is `NetOutOfStep`, and the host sees no read

#### Scenario: A close after the refusal
- GIVEN a stream out of step
- WHEN the session closes it and connects again
- THEN the close reaches the host, the pump forgets the stream's buffer and mark, and the new stream runs

### Requirement: A zero read timeout reads only what is there

A network read asking a zero timeout SHALL take only the bytes, or the end of the stream, already there on the stream when the host reads, waiting for none: with none, the host SHALL answer `TimedOut` at once, arming no timer. Bytes an earlier read left unread in the buffer SHALL NOT count: a coroutine asking whether any byte is there SHALL peek first.

A TLS stream MAY fall short in two cases: plaintext just decrypted MAY wait for the next read when the session's pending records cannot be written, the read answering `TimedOut`; and a peer closing without close_notify MAY read as `Failed` rather than as the end of the stream.

#### Scenario: An idle connection checked before reuse
- GIVEN a connection on which the peer sent nothing and which it did not close
- WHEN a coroutine reads it with a zero timeout
- THEN the host answers `TimedOut` without waiting

#### Scenario: Unread bytes and a zero timeout
- GIVEN a stream whose buffer holds bytes an earlier read left unread, and on which nothing new came
- WHEN a coroutine reads it with a zero timeout
- THEN the host answers `TimedOut`, and the coroutine peeking first sees the unread bytes without asking the host


### Requirement: A read first takes the bytes already unread

`NetRead` SHALL implement `io_free::vocab::Lend`: `NetAsk::read_until` SHALL first peek at the stream's unread bytes through `io_free::driver::PeekOrRead`, and the host SHALL see a read only when its closure needs more than they hold. A host SHALL answer a read with `NetAnswer::filled`, zero bytes meaning the end of the stream.

#### Scenario: A reply already unread
- GIVEN a read that brought two lines, the coroutine consuming the first
- WHEN it reads until the second line's end
- THEN it gets the line and the host sees no read

### Requirement: Writes go out in chunks

`NetWrite` SHALL carry at most `NET_WRITE_CHUNK` bytes it owns. `NetAsk::write` SHALL copy its pieces into chunks of that size, each allocated once at its final size after the previous one was answered, nothing asked for no byte, the first failed chunk stopping it. `NetAsk::write_owned` SHALL hand a buffer fitting one chunk to the host as it is.

#### Scenario: A large write
- GIVEN a coroutine writing 150 KiB in three pieces
- WHEN the host answers each chunk
- THEN it sees three chunks of at most 64 KiB, in order

### Requirement: An interruption stops the coroutine

`NetError::Interrupted` SHALL mean that the host wants the coroutine to stop: a coroutine receiving one SHALL return at once, never absorb it and go on. Whether its stream stays usable SHALL be the protocol's to document: an interruption while waiting idle may leave the stream clean, one in the middle of an exchange leaves it to be closed.

#### Scenario: An interruption mid-exchange
- GIVEN a coroutine waiting for the reply of a command it sent
- WHEN the host answers its read `Interrupted`
- THEN the coroutine returns the error at once and its caller closes the stream

#### Scenario: An interruption while idle
- GIVEN a coroutine waiting for unsolicited data between exchanges
- WHEN the host interrupts its read
- THEN the coroutine returns at once, the stream clean for the protocol to end or reuse


### Requirement: The error enum may grow

`NetError` SHALL be `#[non_exhaustive]`: a variant MAY be added in a minor release, and a consumer matching it SHALL keep a wildcard arm.

#### Scenario: A variant added
- GIVEN a consumer matching `NetError` with a wildcard arm
- WHEN a release adds a variant
- THEN the consumer builds unchanged, the new failure taking its wildcard arm

### Requirement: A connection names its network profile

A connection SHALL ask a `NetConnectTo`, its endpoint and a `NetProfile`, an opaque number the application assigns to a set of TLS settings (trusted certificates, client certificate, provider). The host SHALL open the stream with the settings of that profile, and SHALL upgrade a stream to TLS with the settings of the profile it was opened with. A proxy SHALL NOT be a profile setting: a net module's coroutine decides it.

#### Scenario: Two backends, two profiles
- GIVEN a host holding profile 0 trusting the system roots and profile 1 trusting a private CA
- WHEN one coroutine connects with profile 0 and another with profile 1
- THEN each stream is verified against the trust of its own profile


### Requirement: A connection is opened as configured, a stream as asked

`NetConnect` SHALL ask a connection to an endpoint as the application's configuration says, through a proxy or not: what libraries ask. `NetOpen` SHALL ask a stream to the endpoint itself, the pair of `NetClose`: what a net module's coroutine asks once it decided the route. Both SHALL ask a `NetConnectTo` and SHALL never be refused.

`NetOpen` SHALL join the `Net` group and route to `NetSlot`, asked with `NetAsk::open`, implement `Fallible` and `Forward`, and stay out of `NetIo`; `NetOpenIo` SHALL be the stream requests with `NetOpen` in place of `NetConnect`, the bound of a decision coroutine, which can then not ask the request its module fronts.

#### Scenario: A decision coroutine asking a connect
- GIVEN a decision coroutine bounded by `NetOpenIo`
- WHEN it asks `NetAsk::connect`
- THEN it fails to compile
