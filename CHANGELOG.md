# Changelog

Changes in **fdcx-electrs** relative to upstream **electrs** (© Roman Zeyde, MIT).
Upstream history stays in [RELEASE-NOTES.md](RELEASE-NOTES.md).

## [0.12.3] - 2026-12-18

### Added

- `coin = "ltc"` indexes the Litecoin chain from Litecoin Core (`rest=1`, `rpcserialversion=1`).
- Builds for Windows, cross built on Linux; every parallel block fetch keeps its connection to the node, so indexing does not run out of local ports there.
- `electrum_ws_addr` serves Electrum over WebSocket for web wallets, behind a proxy that does the TLS.

### Changed

- An invalid mempool transaction is logged at most once a minute.

## [0.12.2] - 2026-12-17

### Changed

- Every connection has its own writer: a client that reads slowly waits alone.
- At most 16 requests of one connection wait for their answers.
- New blocks and mempool are synced at least every `wait_duration_secs`, also while requests keep coming.
- A batch answer is at most 16 MB, the calls past it answer an error.
- Subscriptions of all connections together are limited; past it a subscription answers an error, calls without one still work.

## [0.12.1] - 2026-12-11

### Added

- Addresses asked without a subscription that have 100 transactions or more are kept between calls (200,000
  transactions in all), a later call reads only what is new since.

### Fixed

- Index files of `headers` and `txpos` are merged at start and every 100 blocks, their count no longer grows with each block.

## [0.12.0] - 2026-12-10

### Added

- Forked from [electrs](https://github.com/romanz/electrs) v0.12.0.

### Changed

- Network name `main` for FDCX mainnet (`bitcoin` still works).
- Default `fdcxd` RPC ports: 3328 mainnet, 13328 testnet, 13445 regtest.
- Default Electrum ports: 3332 mainnet, 13332 testnet, 13446 regtest.
- Default data directory `~/.fdcx`.
- Help texts, messages and the server banner name FDCX and `fdcxd`; `--network` lists main, testnet and regtest.
- Built without the Prometheus metrics server by default (`--features metrics` adds it).
- RocksDB info log rolls at 10 MB with 2 old files and no statistics dumps, manifest rolls at 64 MB
  (`bindex` 0.1.2 kept in `bindex/`).
- README, configuration docs and example config for FDCX; security reports and contributions go to FDCX,
  package metadata points to `fdcx-chain/fdcx-electrs`, our copyright line next to Roman Zeyde's.

### Removed

- Dockerfiles, CI test scripts and the `contrib/` helper scripts.
- Upstream logo and the upstream install, usage, upgrading, binaries and cookie docs (Bitcoin and Electrum wallet setups).
