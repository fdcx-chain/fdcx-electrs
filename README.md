# fdcx-electrs

Electrum server for **FDCX** (FearDC). A fork of [electrs](https://github.com/romanz/electrs)
v0.12.0 (© Roman Zeyde, MIT) with FDCX defaults: network names, `fdcxd` ports, data directory
and texts.

It keeps an index of every transaction input and output of the FDCX chain, so the balance and
history of any address are answered at once. On FDCX it serves the block explorer's address pages
and the wallet calls of the explorer API that the FearDC wallet uses. It speaks the
[Electrum protocol v1.4](https://electrum-protocol.readthedocs.io/); Electrum wallets for Bitcoin
can not use FDCX.

> Status: mainnet since 2026-12-06. Under active development.

## What it needs

- A synced `fdcxd` on the same machine with `rest=1` (blocks are read over REST) and without
  pruning. `txindex` is not needed.
- Login to `fdcxd`: its cookie file (default) or a user and password (`auth = "USER:PASSWORD"`).
- Disk for the index, about a tenth of the node's `blocks` folder.

Run it for your own explorer or services, not as a public server: it is built for few clients
and has no protection against floods of requests.

## Build (Linux)

Rust 1.85 or newer (from [rustup](https://rustup.rs)) and `libclang` (RocksDB is compiled in):

```bash
sudo apt install --no-install-recommends build-essential libclang-dev
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
. "$HOME/.cargo/env"
cargo build --locked --release
./target/release/electrs --version
```

The Prometheus metrics server is left out by default; `cargo build --release --features metrics`
adds it (see [doc/monitoring.md](doc/monitoring.md)).

## Run

```bash
./target/release/electrs --network main --db-dir ./db
```

| Network (`--network`) | fdcxd RPC | Electrum server | Cookie file |
| --- | --- | --- | --- |
| `main` | 127.0.0.1:3328 | 127.0.0.1:3332 | `~/.fdcx/.cookie` |
| `testnet` | 127.0.0.1:13328 | 127.0.0.1:13332 | `~/.fdcx/testnet3/.cookie` |
| `regtest` | 127.0.0.1:13445 | 127.0.0.1:13446 | `~/.fdcx/regtest/.cookie` |

The first start indexes the whole chain; the server answers once the index has caught up with the
node. All options: `electrs --help` and [doc/config.md](doc/config.md).

## License & provenance

MIT, inherited from electrs. Roman Zeyde's copyright stays in [LICENSE](LICENSE) next to ours.

- **[CHANGELOG.md](CHANGELOG.md)**: what this fork changes.
- **[RELEASE-NOTES.md](RELEASE-NOTES.md)**: upstream electrs history.
- **[SECURITY.md](SECURITY.md)**: reporting security issues.
- The index itself is the [bindex](https://github.com/romanz/bindex-rs) crate of the same author,
  used unchanged ([doc/schema.md](doc/schema.md)).
