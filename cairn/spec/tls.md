---
cairn: spec
capability: tls
status: current
---

# TLS

Streams upgraded to TLS, as the client or the server of the handshake, never over plaintext bytes left unread.

### Requirement: A TLS session names its target and its protocols

A TLS upgrade SHALL ask the stream, the name the server's certificate must carry and the application protocols offered through ALPN; an implicit TLS endpoint SHALL carry its ALPN protocols beside its host, which is the certificate name. The host SHALL verify the asked name, never the one it connected to, and SHALL offer the asked protocols, none skipping ALPN. A host unable to verify the asked name SHALL fail the request.

#### Scenario: An upgrade through a proxy layer
- GIVEN a layer opening an implicit TLS session to `imap.example.org` through an HTTP CONNECT proxy
- WHEN it connects to the proxy in TCP, tunnels, then upgrades
- THEN the upgrade asks `imap.example.org` and the session's ALPN protocols, so the host never verifies the proxy's name

#### Scenario: One host for several protocols
- GIVEN a host shared by coroutines of two protocols
- WHEN each opens a TLS session
- THEN each request carries its own ALPN protocols, and the host offers those of the session that asked


### Requirement: A server accepts TLS with its own settings

`NetTlsAccept` SHALL ask the server side of a TLS handshake on an open stream, naming the stream and the application protocols the coroutine accepts through ALPN, most preferred first, none skipping ALPN. The host SHALL handshake with its own server settings (certificate, key, client authentication), which the request SHALL NOT carry. The request SHALL fail as any network request, SHALL implement `Forward`, its protocols going down as asked. It SHALL belong to the `Net` group and route to `NetSlot`, served by the module owning the stream, and SHALL stay out of `NetIo`, which client coroutines are bounded by: a client never accepts TLS.

#### Scenario: STARTTLS on a server
- GIVEN an SMTP server coroutine reading STARTTLS and answering that it is ready
- WHEN it accepts TLS with `NetAsk::tls_accept`, accepting `smtp`
- THEN the host receives the stream and `smtp`, and no certificate name

#### Scenario: A server accept through a layer
- GIVEN a layer forwarding every request of a server coroutine below
- WHEN the coroutine accepts TLS
- THEN the host below receives the accept with the protocols the coroutine asked


### Requirement: No unread byte crosses a TLS upgrade

`NetAsk::tls_upgrade` and `NetAsk::tls_accept` SHALL refuse the handshake with `NetError::Failed`, its source `TlsUpgradeUnread`, while the stream holds any unread byte, and the host SHALL NOT see it. Through a layer, each level SHALL check its own buffer.

#### Scenario: Plaintext past the reply to STARTTLS
- GIVEN a read bringing the reply to STARTTLS and bytes past it
- WHEN the coroutine consumes the reply and asks the upgrade
- THEN it gets the refusal and the host receives no upgrade

#### Scenario: Plaintext pipelined past STARTTLS
- GIVEN a server reading STARTTLS and a command pipelined after it in one read
- WHEN the server consumes STARTTLS and accepts TLS
- THEN it gets the refusal and the host receives no accept

#### Scenario: Plaintext left below a layer
- GIVEN a layer whose buffer holds the reply only, the bytes past it waiting below
- WHEN the inner coroutine, seeing no unread byte, asks the upgrade or the accept
- THEN the layer refuses it and the host receives no handshake

