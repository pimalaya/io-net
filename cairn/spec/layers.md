---
cairn: spec
capability: layers
status: current
---

# Layers

Every network request passes one level down (`io_free::forward::Forward`), so a layer answering some requests as a coroutine (a proxy handshake, HTTP, a cipher) forwards the rest, and the bytes it holds stay in step with the stream.

### Requirement: Every network request forwards

Each network request SHALL implement `Forward`. A forwarded read SHALL take the bytes already unread below, or the end of the stream, before asking the host for more, SHALL copy as many as the layer's buffer grows to hold and leave the rest below (`io_free::forward::copy`), and SHALL answer `NetError::BufferFull` to the inner read when not a byte fits. A forwarded wait SHALL move a stream's bytes up as a forwarded read does, a datagram whole or not at all, and SHALL pass a deadline or a notification up as is. A forwarded TLS upgrade or accept SHALL go down through `NetAsk`, so each level refuses it while its own buffer holds unread bytes. Every other request, the close included, SHALL go down and up as is: each level's pump forgets a closed stream as it hands the close out.

#### Scenario: A layer's buffer full
- GIVEN a layer whose buffer for a stream reached its limit
- WHEN it forwards the inner coroutine's read
- THEN the inner coroutine gets `NetError::BufferFull`, and the bytes below stay unread

#### Scenario: A reply left below a layer
- GIVEN a peer sending a reply in one read, larger than the layer's buffer is yet, then waiting
- WHEN the inner coroutine reads the reply through the layer
- THEN it gets the whole reply and the host receives one read

#### Scenario: A wait across two layers
- GIVEN two layers forwarding every request over a coroutine waiting on a socket
- WHEN the host answers its wait with a datagram, then the next with its deadline
- THEN the coroutine sees the datagram whole, then the deadline, each with the host's clock, and no layer keeps a byte of the datagram

#### Scenario: A close through a layer
- GIVEN a layer holding unread bytes of a stream in its buffer
- WHEN the inner coroutine closes the stream
- THEN the close reaches the host, and neither the layer's buffer nor the host's keeps the stream

### Requirement: No network request but a write allocates

Driving a network request through the driver and the pump SHALL allocate nothing once the host's buffers exist: reads, peeks and waits. A write SHALL allocate its chunks and nothing else; a datagram sent with its buffer handed back SHALL allocate nothing. A layer forwarding requests SHALL allocate nothing of its own: a forwarded read or datagram is copied into the layer's buffer, a forwarded write's chunk goes down as it is.

#### Scenario: A thousand exchanges
- GIVEN a coroutine reading and peeking a thousand times, then writing a thousand times, directly or through a layer
- WHEN its host answers each request
- THEN the reads and peeks allocate nothing, and each write allocates once

#### Scenario: A thousand datagrams
- GIVEN a coroutine echoing a thousand datagrams from one send buffer, directly or through a layer
- WHEN its host answers each wait with a datagram and hands each send buffer back
- THEN nothing is allocated but the send buffer, once
