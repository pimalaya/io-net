# Contributing guide

Thank you for investing your time in contributing to io-net.

Whether you are a human or an AI agent, read these in order before touching the code:

1. the [Pimalaya README](https://github.com/pimalaya) for what the project is and how its repositories stack;
2. the [Pimalaya CONTRIBUTING](https://github.com/pimalaya/.github/blob/master/CONTRIBUTING.md) guide, which chains to the shared architecture and guidelines;
3. the inline header documentation, starting with src/lib.rs: it is the architecture document of this crate, and io-free's src/lib.rs the one of the core it plugs into;
4. the [cairn/](./cairn) folder for the development history and living plans (the Cairn convention: spec/, changes/, log/).

Everything below documents only what differs from the Pimalaya standards.

## Cairn

This repository follows [Cairn](https://github.com/pimalaya/cairn): a living spec, reviewable change proposals and a dated log, kept next to the code. Non-trivial work starts with a change folder under cairn/changes, and nothing behavioural is done until its delta is folded into cairn/spec and an entry is appended to cairn/log. The activation stanza is [AGENTS.md](./AGENTS.md).

Every io- protocol crate asking the network is written on these requests, and every net host answers them: name the consumers a change moves in the proposal.

## No features

The crate has no cargo feature: it is no_std with alloc, and pulls no crate but io-free. There is a single build to check.

## Miri

The crate holds no `unsafe`, but its tests drive io-free's driver and pump through every network request, layers included. A change to a request's hooks (`handles`, `closes`, `unread_handles`, `wake`, `refuse`) or to a forward runs the suite under Miri, with both aliasing models, from the nightly `fuzz` devShell of io-free's flake (`nix develop ../io-free#fuzz`):

```sh
nix develop ../io-free#fuzz --command env MIRIFLAGS=-Zmiri-symbolic-alignment-check cargo miri test
nix develop ../io-free#fuzz --command env MIRIFLAGS="-Zmiri-tree-borrows -Zmiri-symbolic-alignment-check" cargo miri test
```

## Coverage

The suite aims at full line coverage, measured with tarpaulin from the devshell; .tarpaulin.toml keeps cairn/ out of the figure:

```sh
cargo tarpaulin --all-features --engine llvm --out Stdout
```

## Allocations

No network request allocates but a write's chunks, and no buffer filled from the network holds more than its limit. tests/allocations.rs checks both with a global allocator counting per thread, which needs no dependency. A change that allocates on a request path, or a new buffer fed by a peer, extends it.
