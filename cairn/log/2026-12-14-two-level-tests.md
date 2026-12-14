---
cairn: log
change: two-level-tests
landed: 2026-12-14
---

# Tests on two levels, first pass

GUIDELINES tests-002 and the owner's rulings of 2026-12-14 (io-free cairn/changes/family-two-level-tests) carried out on io-net, row by row from cairn/changes/two-level-tests. No production behaviour changed: only tests moved, and inline-qualified paths became imports.

- The pure tests went to the test modules closing src/: `NetError`'s display and source, the refusals of a dropped run read as `NetOutOfStep` and `NetTooManyStreams` (rewritten on `refuse` and `From<Refused>` instead of a host replaying a wire), the handles a wait, a send and a bind touch, the datagram filter and the handle limits, the `Net` group's variant, `take` and answer check, and the two layer type properties.
- The fake `net_table` catalogue test became a type-level test: every network request, datagram ones included, routes to `NetSlot`.
- tests/run.rs, tests/app.rs and tests/app_async.rs are gone with their fake net and env modules: their rows were io-free's machinery, tested by io-free under the same names or, for the catalogue rows ruling 11 moved out of io-free, by io-net-std with its real net module (tasks.md lists each cover).
- The hand-driven tests stay in tests/ on their drivers (ruling 10); tests/allocations.rs stays alone in its binary (ruling 9).
- `net_group!` is embedded by its bare name after `use io_net::net_group;`, in the tests and in its own doc.

Left open: the three io-free tests of tests/datagram.rs (Q2) and tests/readme.rs (Q3) wait on the owner. The change stays active.

Counts per binary, before then after: lib 0 then 15, allocations 6 then 6, api 20 then 19, app 7 then gone, app_async 2 then gone, datagram 16 then 12, groups 4 then 1, layers 4 then 4, nesting 9 then 7, readme 1 then 1, run 11 then gone, tls 5 then 5.
