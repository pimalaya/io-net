---
cairn: spec
capability: push
status: current
---

# Push protocols

Datagram sockets and the one wait a protocol driven by events loops on, on the same pull core: one request at a time, timers kept as values.

### Requirement: Datagrams keep their boundaries

A datagram socket SHALL be bound with `NetBind` and SHALL send with `NetSendTo`, whose reply hands the emptied buffer back. The host SHALL send a datagram whole or fail. A datagram received SHALL reach the coroutine whole and alone, in one wake carrying its peer: what the coroutine leaves unconsumed SHALL be dropped once the wake returns, so the next wake starts on the next datagram. A layer SHALL move a datagram up whole, or drop it and fail the inner wait with `NetError::BufferFull` when its buffer cannot hold it, never cut it.

#### Scenario: A datagram half read
- GIVEN a coroutine consuming 2 bytes of a 4-byte datagram
- WHEN the next datagram, of 2 bytes, comes
- THEN the coroutine sees those 2 bytes only, and the buffer holds nothing once it returns

#### Scenario: A datagram larger than a layer's buffer
- GIVEN a layer whose buffer holds at most 4 bytes
- WHEN a 9-byte datagram comes below, then a 4-byte one
- THEN the inner wait fails with `BufferFull`, and the next wait sees the 4-byte datagram alone

#### Scenario: A send buffer handed back
- GIVEN a coroutine sending a datagram from a buffer of its own
- WHEN the host answers the send
- THEN the coroutine gets that buffer back, emptied, its capacity kept


### Requirement: A wait is asked again after every wake

`NetWait` SHALL end at the first of a datagram or a stream's bytes on one of its handles (at most `NET_WAIT_HANDLES`), its deadline, or a notification. The deadline SHALL be absolute, on the host's clock (io-time's `TimeNow`). Each wake the host answers SHALL carry the host's clock, a coroutine asking the wait again after each wake with its earliest deadline, nothing left in flight to cancel. A wake the pump answers itself SHALL carry no clock (`None`).

A `NetFilter` SHALL describe the datagrams a wait takes as plain data (a peer compared by address and port, a first-byte range, bytes at an offset), which a host or a layer applies without running the coroutine; bytes of a stream SHALL never be filtered.

#### Scenario: A retransmission timer
- GIVEN a coroutine waiting for a response until a deadline it computed from the last wake's clock
- WHEN the deadline passes with nothing received
- THEN the host answers `Deadline` with its clock, and the coroutine retransmits and waits again with its next deadline

#### Scenario: A peer's flow label changing
- GIVEN a wait filtering datagrams from an IPv6 peer
- WHEN a datagram comes from that address and port with another flow label
- THEN the filter takes it


### Requirement: A wait on unread bytes ends at once

`NetWait` SHALL list its handles as the ones the pump checks for unread bytes (`Request::unread_handles`) and build its wake from them (`Request::wake`): a watched stream already holding unread bytes SHALL end the wait at once, unseen by the host. A host SHALL answer a wait with `NetAnswer::received` for a datagram and `NetAnswer::streamed` for a stream's bytes, each with its clock; a layer SHALL answer a forwarded one with `NetAnswer::woken`.

#### Scenario: Bytes left by a read
- GIVEN a coroutine that left bytes unread on a stream
- WHEN it waits on that stream
- THEN it wakes at once on those bytes, without the host's clock, and the host sees no wait

### Requirement: A notification is not an interruption

`NetWoken::Notified` SHALL mean that the application has something for the coroutine, to ask with a request of its own: the coroutine SHALL go on. Only `NetError::Interrupted` SHALL stop a waiting coroutine.

#### Scenario: A notification while waiting
- GIVEN a coroutine waiting on its socket
- WHEN the host answers the wait `Notified`
- THEN the coroutine asks what it was notified of and waits again

