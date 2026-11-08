# Changelog

Changes in **fdcx-electrs** relative to upstream **electrs** (© Roman Zeyde, MIT).
Upstream history stays in [RELEASE-NOTES.md](RELEASE-NOTES.md).

## [Unreleased]

### Added

- Forked from [electrs](https://github.com/romanz/electrs) v0.12.0.

### Changed

- Network name `main` for FDCX mainnet (`bitcoin` still works).
- Default `fdcxd` RPC ports: 3328 mainnet, 13328 testnet, 13445 regtest.
- Default Electrum ports: 3332 mainnet, 13332 testnet, 13446 regtest.
- Default data directory `~/.fdcx`.
- Help texts, messages and the server banner name FDCX and `fdcxd`.
- Built without the Prometheus metrics server by default (`--features metrics` adds it).

### Removed

- Dockerfiles, CI test scripts and the `contrib/` helper scripts.
