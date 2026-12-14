---
cairn: tasks
change: two-level-tests
---

# Tasks

- [x] Owner rulings on Q6 (family): answered by ruling 10, the 48 H tests stay in tests/ on their hand drivers.
- [ ] Owner rulings on Q2 (three io-free tests of tests/datagram.rs) and Q3 (tests/readme.rs): open, rows left as they are.
- [x] Write the U tests as pure unit tests in src/: `NetError` display and source (src/lib.rs); the 3 refusal tests of tests/run.rs against `refuse`, `handles`, `closes` and `From<Refused> for NetError` (src/lib.rs, src/wait.rs, src/datagram.rs); the 4 filter and handle tests (src/datagram.rs, src/wait.rs); the 3 group tests (src/lib.rs); the 2 type-level layer tests (src/forward.rs). The readme check waits on Q3.
- [x] Rewrite the F test one_net_module_owns_streams_and_sockets as a type-level unit test of the `Route` impls (every request, datagram ones included, routes to `NetSlot`).
- [x] Delete tests/run.rs (8 D, 3 U moved) and tests/app_async.rs (2 D).
- [x] Delete the rest of tests/app.rs with its fake net and env modules (5 D rows, covers in io-net-std and io-free).
- [x] Place the 48 H tests as Q6 rules: tests/api.rs, datagram.rs, groups.rs, layers.rs, nesting.rs and tls.rs stay as they are (ruling 10).
- [x] Leave tests/allocations.rs alone in its binary (ruling 9): it already drives by hand.
- [x] Inline-qualified paths replaced by imports: `group io_net::net_group` (tests/datagram.rs, tests/groups.rs, the doc of `net_group!`), `io_free::app!` and `io_free::vocab!` (tests/app.rs), `io_net::connect::NetOpen` (tests/app.rs), `std::net::SocketAddr` (tests/allocations.rs).
- [x] Gate: `cargo fmt --check`, `cargo clippy --all-targets --all-features -- -D warnings` (no features besides the default), `cargo test`, cairn/verify.sh; counts per binary before (85 in 11 tests/ binaries, lib 0) and after, each missing test named with its reason.
- [x] Log 2026-12-14-two-level-tests.md. The change stays active until the app.rs rows and Q2, Q3 are done (no spec moves: io-net's spec names no test layout).

## Moves

| From | To |
| --- | --- |
| tests/api.rs a_timeout_and_an_end_of_stream_display_without_source | src/lib.rs, same name |
| tests/run.rs a_run_dropped_mid_command_refuses_the_next (U) | src/lib.rs a_stream_request_refused_out_of_step_fails_as_a_lost_connection |
| tests/run.rs a_run_touching_too_many_streams_is_refused_until_one_closes (U) | src/lib.rs a_stream_request_refused_for_too_many_streams_names_it |
| tests/run.rs a_dropped_wait_marks_every_stream_it_watched (U) | src/wait.rs a_wait_touches_every_watched_handle and src/datagram.rs a_send_touches_its_socket_and_a_bind_none |
| tests/datagram.rs filters_take_by_peer_first_byte_and_bytes, a_filter_ignores_the_flow_label, filter_bytes_past_the_limit_panic | src/datagram.rs, same names |
| tests/datagram.rs handles_past_the_limit_panic | src/wait.rs, same name |
| tests/groups.rs a_group_travels_in_one_variant, take_picks_a_request_through_the_group, a_group_request_answered_with_another_variant | src/lib.rs, same names |
| tests/nesting.rs a_relay_is_written_once_for_any_vocabulary, a_coroutine_through_layers_stays_send | src/forward.rs, same names (type-level: both relays build and are `Send`) |
| tests/app.rs one_net_module_owns_streams_and_sockets (F) | src/lib.rs every_network_request_routes_to_the_net_slot |

## D covers

| Row deleted | Covering repository and test |
| --- | --- |
| tests/run.rs a_completed_run_leaves_the_stream_in_step | io-free tests/run.rs, same name |
| tests/run.rs a_new_stream_runs_again | io-free tests/run.rs, same name |
| tests/run.rs a_refused_run_sees_no_byte_left_by_the_dropped_one | io-free tests/run.rs, same name |
| tests/run.rs a_pump_nested_in_an_answer_runs | io-free tests/run.rs, same name |
| tests/run.rs a_pump_never_resumed_marks_nothing | io-free tests/run.rs, same name |
| tests/run.rs a_run_unwound_mid_command_marks_the_buffers | io-free tests/run.rs, same name |
| tests/run.rs a_run_dropped_mid_reply_refuses_only_its_stream | io-free tests/run.rs, same name |
| tests/run.rs a_run_dropped_after_a_close_marks_only_its_open_streams | io-free tests/run.rs, same name |
| tests/app.rs an_overridden_module_answers_in_its_slot | io-free tests/app.rs, same name (kept there, owner row of io-free) |
| tests/app_async.rs an_async_catalogue_runs_a_fronted_connect | io-free tests/app_async.rs, same name (kept there, blocked by the family's async net host question) |
| tests/app_async.rs a_dropped_run_marks_its_stream_until_closed | io-free tests/app_async.rs, same name (same) |
| tests/app.rs a_library_coroutine_runs_on_the_catalogue | io-net-std tests/answer.rs every_request_of_the_group_is_answered |
| tests/app.rs a_connect_goes_through_the_net_module_front | io-free tests/app.rs a_connect_goes_through_the_module_front (kept there: the front's env read through a real env module is not carried in io-net-std) and io-net-std tests/proxy.rs tunnels_without_authentication |
| tests/app.rs a_run_closing_a_stream_clears_its_out_of_step_mark | io-net-std tests/catalogue.rs closing_a_stream_clears_its_out_of_step_mark |
| tests/app.rs an_application_sizes_the_read_buffers | io-net-std tests/catalogue.rs an_application_sizes_the_read_buffers |
| tests/app.rs a_layer_forwards_an_open_into_the_catalogue | io-net-std tests/catalogue.rs a_layer_forwards_its_requests_into_the_catalogue |
