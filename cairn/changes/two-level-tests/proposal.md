---
cairn: change
id: two-level-tests
status: active
created: 2026-12-14
---

# Tests on two levels (GUIDELINES tests-002)

## Why

GUIDELINES tests-002 and the owner's rulings 1 to 9 of 2026-12-14 (io-free cairn/changes/family-two-level-tests) leave a crate two levels of tests: unit tests in src/ with no network, a coroutine driven by hand; integration tests in tests/ running production code through the public interface against real implementations (test accounts, a local container, the OS with a real peer). A hand-written peer or host module is a fake and goes. This proposal is the inventory, revised after the rulings and the correction on hand drivers; it changes no code.

io-net holds requests only: no host, no socket. Its 85 tests all live in tests/. Read again on 2026-12-14, every helper but those of tests/app.rs and tests/app_async.rs is a hand driver: a `Pump` resumed by the test, each yield answered in process with a canned reply, no socket and no peer. The `Peer` of tests/layers.rs and tests/nesting.rs is such a driver too (a read past its bytes answered `NetError::Interrupted`), and so are the relay and cipher layers (coroutines of the test, pumping an inner coroutine by hand). Only tests/app.rs and tests/app_async.rs hold fakes: net and env modules standing in for a host inside `app!` catalogues.

What is io-net's own code and what is io-free's decides the duplicates. io-free's tests run on a test domain of its own (io-free tests/common), so a test of `NetAsk::read_until` here is not a duplicate of io-free's `read_until_*` tests. What is purely io-free machinery (`app!` catalogues, the out-of-step marking of a dropped run, `Pump::answer`) is a duplicate where io-free tests it under the same name, and belongs to io-free where it does not.

## Counts

Pure unit tests in src/: none (src/ has no test module).

Classified: 85 tests, all in tests/.

| Category | Count | Where |
| --- | --- | --- |
| D, duplicate | 16 | run.rs 8, app.rs 6, app_async.rs 2 |
| U, unit | 14 | api.rs 1, run.rs 3, datagram.rs 4, groups.rs 3, nesting.rs 2, readme.rs 1 |
| H, hand driver in tests/ | 48 | api.rs 19, datagram.rs 12 (3 of them io-free's, Q2), groups.rs 1, layers.rs 4, nesting.rs 7, tls.rs 5 |
| F, fake module | 1 | app.rs 1 |
| C, coroutine by hand needed | 0 | |
| O, orchestration | 0 | a library |
| P, policy | 0 | io-net has no host |
| G, global instrument | 6 | allocations.rs 6, driven by hand today |
| I, integration | 0 | |
| K, keep otherwise | 0 | |

Per test binary today (test attributes counted, no build): allocations 6, api 20, app 7, app_async 2, datagram 16, groups 4, layers 4, nesting 9, readme 1, run 11, tls 5; lib 0. After the change: 16 D deleted with app.rs, app_async.rs and run.rs; allocations 6 stays alone in its binary (ruling 9); the 14 U and the F rewrite land in the lib's test modules (15); the 48 H stay in their binaries or move to the lib as Q6 rules (45 if Q2 moves the 3 io-free tests to io-free).

## Tables

### tests/api.rs

Helper: `host` (lines 40-101, 62 lines), a hand driver answering each `App` request with a canned reply, one byte per read; `line` (104-121, 18 lines) is a coroutine of the test. Every H target is the named `NetAsk` method or `Request` impl of src/lib.rs.

| Test | Cat. | Reason | Target |
| --- | --- | --- | --- |
| every_stream_request_reaches_the_host | H | Each stream request asked through `NetAsk`; helper `host`. | `NetAsk` methods, one resume each |
| a_network_request_asked_through_yield_keeps_what_the_closure_returns | H | `NetAsk::read` keeps the closure's value; `host`. | `NetAsk::read` |
| a_read_timeout_reaches_the_host | H | The timeout in `NetReadParams`; `host`. | `NetAsk::read_timeout` |
| read_until_fails_at_eof | H | Failure path: EOF; `host`. | `NetAsk::read_until` |
| a_closed_stream_reads_from_a_new_buffer | H | Close then reopen under the handle; `host`. | `NetClose::closes`, `read_until` |
| closing_a_stream_forgets_its_unread_bytes_whatever_the_host_does | H | Close forgets the buffer; pump inline. | `NetClose::closes` |
| a_read_answered_with_filled_lends_the_bytes_recorded | H | `filled` answer to a read; pump inline. | `Lend for NetRead` |
| a_failed_read_keeps_the_host_error_whole | H | Failure path: `NetError::Failed` keeps its source; pump inline. | `NetAsk::read`, `NetError::source` |
| an_interrupted_read_consumes_nothing | H | `Interrupted` answered, the protocol goes on; pump inline. | `NetAsk::read_until` |
| a_full_buffer_fails_the_read | H | `From<ReadBufferFull>`; pump inline. | `NetAsk::read` |
| a_timeout_and_an_end_of_stream_display_without_source | U | `Display` and `source` of two variants, no coroutine. | `NetError` |
| a_failed_write_stops_at_its_chunk | H | Failure path: a failed chunk ends the write; pump inline. | `NetAsk::write` |
| a_failed_connect_upgrade_and_close_reach_the_coroutine | H | Failure path for three requests; pump inline. | `connect`, `tls_upgrade`, `close` |
| a_large_write_is_split_in_chunks_and_an_empty_one_asks_nothing | H | Chunking at `NET_WRITE_CHUNK`; `host`. | `NetAsk::write` |
| an_owned_write_is_chunked_only_past_one_chunk | H | Owned write handed over; `host`. | `NetAsk::write_owned` |
| read_until_completes_on_buffered_bytes_without_a_read | H | The peek folded in; `host`. | `NetAsk::read_until` |
| read_until_on_an_ended_stream_fails_without_a_read | H | Ended stream; `host`. | `NetAsk::read_until` |
| read_until_on_an_empty_buffer_reads_at_once | H | One resume per request; `host`. | `NetAsk::read_until` |
| a_read_over_no_buffer_fails_as_a_full_buffer | H | No buffer at all; `host`. | `NetAsk::read` |
| an_end_of_stream_over_no_buffer_ends_the_read | H | EOF over no buffer; `host`. | `NetAsk::read` |

### tests/run.rs (a run dropped mid-command)

Helpers: `Host` (46-103, 58 lines) and `Streams` (348-444, 97 lines), hand drivers answering reads from a shared `Wire` in process; `run_once` and `streams_once` (8 lines each) poll once. The marking is io-free's pump, tested by io-free tests/run.rs under the same names on its own domain. What is io-net's is each request's `handles`, `refuse` and `closes`, and `From<Refused> for NetError`: those become pure unit tests needing no driver.

| Test | Cat. | Reason | Target |
| --- | --- | --- | --- |
| a_run_dropped_mid_command_refuses_the_next | U | io-net's part: a refused stream request reads as `Failed(NetOutOfStep)`. | `NetRead::refuse`, `NetWrite::refuse`, `From<Refused> for NetError` |
| a_completed_run_leaves_the_stream_in_step | D | io-free tests/run.rs a_completed_run_leaves_the_stream_in_step. | delete |
| a_new_stream_runs_again | D | io-free tests/run.rs a_new_stream_runs_again. | delete |
| a_refused_run_sees_no_byte_left_by_the_dropped_one | D | io-free tests/run.rs a_refused_run_sees_no_byte_left_by_the_dropped_one. | delete |
| a_pump_nested_in_an_answer_runs | D | io-free tests/run.rs a_pump_nested_in_an_answer_runs. | delete |
| a_pump_never_resumed_marks_nothing | D | io-free tests/run.rs a_pump_never_resumed_marks_nothing. | delete |
| a_run_unwound_mid_command_marks_the_buffers | D | io-free tests/run.rs a_run_unwound_mid_command_marks_the_buffers. | delete |
| a_run_dropped_mid_reply_refuses_only_its_stream | D | io-free tests/run.rs a_run_dropped_mid_reply_refuses_only_its_stream. | delete |
| a_run_dropped_after_a_close_marks_only_its_open_streams | D | io-free tests/run.rs a_run_dropped_after_a_close_marks_only_its_open_streams; `NetClose::closes` is covered by the U row of api.rs. | delete |
| a_run_touching_too_many_streams_is_refused_until_one_closes | U | io-net's part: `Failed(NetTooManyStreams)`. | `From<Refused> for NetError` |
| a_dropped_wait_marks_every_stream_it_watched | U | io-net's part: a wait names every watched handle, a send its socket, a bind none. | `NetWait::handles`, `NetSendTo::handles`, `NetBind` |

### tests/app.rs and tests/app_async.rs (catalogues over fake modules)

Every test here runs on an `app!` catalogue whose net and env modules are fakes (see Seams). The D rows go with them.

| Test | Cat. | Reason | Target |
| --- | --- | --- | --- |
| a_library_coroutine_runs_on_the_catalogue | D | io-free tests/app.rs a_library_coroutine_runs_on_the_catalogue. | delete |
| a_connect_goes_through_the_net_module_front | D | io-free tests/app.rs a_connect_goes_through_the_module_front. | delete |
| an_overridden_module_answers_in_its_slot | D | io-free tests/app.rs an_overridden_module_answers_in_its_slot. | delete |
| a_run_closing_a_stream_clears_its_out_of_step_mark | D | io-free tests/app.rs closing_a_stream_clears_its_out_of_step_mark. | delete |
| an_application_sizes_the_read_buffers | D | io-free tests/app.rs an_application_sizes_the_read_buffers. | delete |
| one_net_module_owns_streams_and_sockets | F | Runs on `whole::App` over the fake `net_table`. io-net's part is that every request, datagram ones included, routes to `NetSlot`. | rewrite as a type-level unit test of the `Route` impls of src/lib.rs and src/datagram.rs; the fake goes |
| a_layer_forwards_an_open_into_the_catalogue | D | io-free tests/app.rs a_layer_forwards_its_requests_into_the_catalogue; the as-is forward of `NetOpen` is the macro arm of src/forward.rs, covered by layers.rs a_close_forgets_the_stream_at_every_level. | delete |
| an_async_catalogue_runs_a_fronted_connect | D | io-free tests/app_async.rs an_async_catalogue_runs_a_fronted_connect. | delete |
| a_dropped_run_marks_its_stream_until_closed | D | io-free tests/app_async.rs a_dropped_run_marks_its_stream_until_closed. | delete |

### tests/datagram.rs

Helpers: `wait_on` (72-99, 28 lines, a coroutine of the test), `fill_on` (108-122, 15), `fill` (124-130, 7), `next_wait` (133-147, 15), hand drivers answering a wait in process; `relay` (391-405, 15), a layer pumping an inner coroutine by hand.

| Test | Cat. | Reason | Target |
| --- | --- | --- | --- |
| a_datagram_left_half_read_is_dropped_whole | H | A wake's datagram dropped with what is left; `fill`, `next_wait`. | `NetAsk::wait`, src/wait.rs |
| unread_bytes_of_a_stream_end_the_next_wait_unseen_by_the_host | H | Unread bytes end the wait without the host; `fill`. | `NetWait`, `NetAsk::wait` |
| a_wait_takes_the_first_watched_handle_holding_bytes | H | Order of the handles; `fill_on`. | `NetWait` |
| an_ended_stream_and_an_empty_datagram_reach_the_host | H | No byte, the host answers; `next_wait`. | `NetWait` |
| a_kept_request_is_answered_once | H | `Pump::answer` after the answer was dropped: io-free's API, tested nowhere in io-free. | io-free src/pump.rs; Q2 |
| a_kept_request_never_answered_still_panics | H | Same, the panic. | io-free src/pump.rs; Q2 |
| a_send_hands_its_buffer_back_and_take_sorts_requests | H | `NetSendTo` hands the buffer back; `take` sorts; pump inline. | `NetAsk::send_to`, src/datagram.rs |
| filters_take_by_peer_first_byte_and_bytes | U | Pure. | `NetFilter::matches` |
| a_filter_ignores_the_flow_label | U | Pure. | `NetFilter::matches` |
| filter_bytes_past_the_limit_panic | U | Pure. | `NetFilter::bytes_at` |
| handles_past_the_limit_panic | U | Pure. | `NetHandles::push`, src/wait.rs |
| a_wait_crosses_two_layers | H | A forwarded wait; `relay`. | `Forward for NetWait`, src/forward.rs |
| bytes_left_below_a_layer_never_reach_the_host | H | Bytes below end the forwarded wait; `relay`. | `Forward for NetWait` |
| a_datagram_too_large_for_a_layer_is_dropped_whole | H | Failure path: `BufferFull` below, dropped whole; `relay`. | `Forward for NetWait` |
| a_pump_runs_a_dyn_future | H | A `Pump` over `dyn Future`: io-free's property. | io-free src/pump.rs; Q2 |
| a_grouped_wait_takes_unread_bytes | H | The `Net` group embedded, waits answered from unread bytes; pump inline. | `NetWait` through the group |

### tests/groups.rs

Helper: `frozen` (49-64, 16 lines), a layer answering the test's own `Now` request and relaying the rest by hand.

| Test | Cat. | Reason | Target |
| --- | --- | --- | --- |
| a_group_forwards_from_a_vocabulary_embedding_it | H | The `Net` group's forward from an embedding vocabulary; `frozen`. | src/forward.rs |
| a_group_travels_in_one_variant | U | A type property of the `Net` group. | the group declaration of src/lib.rs |
| take_picks_a_request_through_the_group | U | `take` into the group. | same |
| a_group_request_answered_with_another_variant | U | The answer's variant check. | same |

### tests/layers.rs and tests/nesting.rs

Helpers in layers.rs: `relay` (76-90, 15 lines), `xor` (96-145, 50), `peer` (160-236, 77). In nesting.rs: `relay_any` (49-69, 21), `relay` (73-75), `peer` (92-134, 43). Each `peer` answers reads from a byte slice in chunks, a read past the end with `Interrupted`, counted as a stall: a hand driver, nothing listens and no protocol is spoken.

| Test | Cat. | Reason | Target |
| --- | --- | --- | --- |
| data_riding_with_a_reply_crosses_two_layers | H | A peek between replies through two layers; layers.rs `relay`, `peer`. | `Forward for NetRead` |
| a_cipher_between_relays_whatever_the_chunking | H | A layer answering reads and writes itself; `xor`, `relay`, `peer`. | `Forward` impls |
| failures_cross_three_layers_and_stop_there | H | Failure path through layers; `relay`, `peer`. | `Forward` impls |
| a_close_forgets_the_stream_at_every_level | H | Close forwarded as is; `relay`, `peer`. | the as-is arm of src/forward.rs |
| a_forwarded_read_takes_the_bytes_left_below_first | H | Bytes below first; nesting.rs `relay`, `peer`. | `Forward for NetRead` |
| a_second_reply_left_below_is_read_without_the_peer | H | No request to the peer; same. | `Forward for NetRead` |
| three_layers_deep_lose_nothing_whatever_the_chunking | H | Chunking across levels; same. | `Forward for NetRead` |
| an_upgrade_over_unread_bytes_is_refused | H | Failure path: `TlsUpgradeUnread`; `peer`. | `NetTlsUpgrade` refusal |
| a_forwarded_upgrade_over_bytes_left_below_is_refused | H | Same, one level down; `relay`, `peer`. | `Forward for NetTlsUpgrade` |
| a_clean_upgrade_crosses_the_layers | H | Upgrade forwarded; `relay`, `peer`. | `Forward for NetTlsUpgrade` |
| the_end_of_the_stream_crosses_the_layers | H | EOF forwarded; `relay`, `peer`. | `Forward for NetRead` |
| a_relay_is_written_once_for_any_vocabulary | U | A type property: one relay for any vocabulary. | src/forward.rs |
| a_coroutine_through_layers_stays_send | U | A type property: `Send`. | src/forward.rs |

### tests/tls.rs

Helpers: `proxy` (58-99, 42 lines), `serve` (186-212, 27), `relay` (247-260, 14), all hand drivers or layers pumping by hand.

| Test | Cat. | Reason | Target |
| --- | --- | --- | --- |
| a_tls_upgrade_through_a_proxy_names_the_target | H | Name and ALPN reach the host past a layer; `proxy`. | `Forward for NetTlsUpgrade` |
| a_server_accepts_tls_with_its_protocols | H | The accept's protocols; `serve`. | `NetAsk::tls_accept` |
| an_accept_over_unread_bytes_is_refused | H | Failure path; `serve`. | `NetTlsAccept` refusal |
| a_forwarded_accept_goes_down_as_asked | H | Accept forwarded; `relay`. | `Forward for NetTlsAccept` |
| a_forwarded_accept_over_bytes_left_below_is_refused | H | Failure path one level down; `relay`. | `Forward for NetTlsAccept` |

### tests/allocations.rs (ruling 9)

A counting `#[global_allocator]` and `count` (lines 31-101); hand drivers `host` (117-142, 26 lines), `answer_every` (225-251, 27), `relay` (255-269, 15), `answer_datagrams` (363-391, 29). Already alone in its binary and driven by hand: it stays as is.

| Test | Cat. | Reason | Target |
| --- | --- | --- | --- |
| a_write_allocates_each_chunk_once | G | Allocation count of a write, by hand. | stays |
| an_owned_write_hands_its_buffer_over | G | No copy of an owned write, by hand. | stays |
| no_request_but_a_write_allocates | G | Every other request allocates nothing, by hand. | stays |
| a_layer_forwards_without_allocating | G | Forwarding allocates nothing, by hand. | stays |
| a_datagram_allocates_nothing | G | Datagram path, by hand. | stays |
| a_wait_on_unread_bytes_allocates_nothing | G | Wait answered from the buffer, by hand. | stays |

### tests/readme.rs

| Test | Cat. | Reason | Target |
| --- | --- | --- | --- |
| readme_shows_the_hello_example | U | A text check of README.md against examples/hello.rs, no I/O. | src/lib.rs test module (`include_str!` works there too), or Q3 |

## Seams

Production code: none. src/ holds no `#[cfg(test)]` item, no test-only constructor, variant or constant.

Fakes in tests/ (modules standing in for a host inside an `app!` catalogue), all deleted with the D rows and the F rewrite:

| File | Lines | Count | What |
| --- | --- | --- | --- |
| tests/app.rs | 66-146 | 81 | `peer`, a scripted `NetPeer` serving the `Net` group |
| tests/app.rs | 150-249 | 100 | `net_proxy`, a net module routing through a line-based proxy |
| tests/app.rs | 252-293 | 42 | `env_map`, an env module over a map |
| tests/app.rs | 296-329 | 34 | `env_none`, an env module answering nothing |
| tests/app.rs | 333-417 | 85 | `net_table`, a net module owning streams and sockets |
| tests/app.rs | 419-467 | 49 | the `whole`, `direct` and `proxied` catalogues, their `Config` and `config` |
| tests/app_async.rs | 43-143 | 101 | `net_async`, an asynchronous net module |
| tests/app_async.rs | 146-193 | 48 | `env_async`, an asynchronous env module |
| tests/app_async.rs | 195-215 | 21 | `tokio_like` and the `block_on` executor |

Hand drivers in tests/ (not fakes; their place is Q6): api.rs 62 + 18, datagram.rs 80, groups.rs 16, layers.rs 142, nesting.rs 67, tls.rs 83, run.rs 155 + 16 (deleted with the D rows; the U rows need none), allocations.rs 97 (stays, ruling 9).

## Integration gaps

None in io-net. It holds requests and no host: nothing here reaches a socket, a file or an account. Every request reaches the OS through io-net-std, whose integration level (loopback sockets to real peers, 3proxy in a container) is where a gap would be filled.

## Questions for the owner

- Q6 (family question, not decided here): the 48 H tests drive a coroutine by hand from tests/ through the helpers above. They move down to src/ (src/lib.rs, src/forward.rs, src/tls.rs, src/datagram.rs, src/wait.rs test modules, each helper copied where it is used, or kept once in the crate), or they stay in tests/.
- Q2: three H tests of tests/datagram.rs test io-free, not io-net: `Pump::answer` on a kept request (two) and a pump over `dyn Future`. io-free's own tests do not cover them. Move them to io-free's unit tests (src/pump.rs) in a change there, or keep them here until then?
- Q3: tests/readme.rs is neither a coroutine nor an integration test. Move it to the src/lib.rs test module, or make README.md the crate's doc (`#![doc = include_str!("../README.md")]`) so the doctest compiles it and examples/hello.rs goes?
- Q1 of the earlier draft (allocations) is answered by ruling 9; Q4 (no integration level here) is answered by the gaps section above unless the owner wants otherwise.
