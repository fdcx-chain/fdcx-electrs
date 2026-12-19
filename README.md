# fdcx-electrs

Electrum server for **FDCX** (FearDC). A fork of [electrs](https://github.com/romanz/electrs)
v0.12.0 (© Roman Zeyde, MIT) with FDCX defaults: network names, `fdcxd` ports, data directory
and texts.

It keeps an index of every transaction input and output of the FDCX chain, so the balance and
history of any address are answered at once. On FDCX it serves the block explorer's address pages
and the wallet calls of the explorer API that the FearDC wallet uses. It speaks the
[Electrum protocol v1.4](https://electrum-protocol.readthedocs.io/); Electrum wallets for Bitcoin
can not use FDCX.

With `coin = "ltc"` it indexes the Litecoin chain from Litecoin Core instead, for the swaps
between FDCX and Litecoin.

With `electrum_ws_addr` it also speaks Electrum over WebSocket for web wallets, behind a proxy that
does the TLS (Caddy, IIS).

> Status: mainnet since 2026-12-06. Under active development.

## What it needs

- A synced `fdcxd` on the same machine with `rest=1` (blocks are read over REST) and without
  pruning. `txindex` is not needed.
- Login to `fdcxd`: its cookie file (default) or a user and password (`auth = "USER:PASSWORD"`).
- Disk for the index, about a tenth of the node's `blocks` folder.
- Litecoin: Litecoin Core with `rest=1` and `rpcserialversion=1`, see [doc/config.md](doc/config.md).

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

## Build (Windows, cross built on Linux)

The MinGW compiler with posix threads and Rust's Windows target, then a static build (no MinGW
DLLs beside `electrs.exe`):

```bash
sudo apt install --no-install-recommends g++-mingw-w64-x86-64-posix libclang-dev
sudo update-alternatives --set x86_64-w64-mingw32-gcc /usr/bin/x86_64-w64-mingw32-gcc-posix
sudo update-alternatives --set x86_64-w64-mingw32-g++ /usr/bin/x86_64-w64-mingw32-g++-posix
rustup target add x86_64-pc-windows-gnu
export CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER=x86_64-w64-mingw32-gcc
export RUSTFLAGS="-C link-arg=-static"
export CXXSTDLIB_x86_64_pc_windows_gnu="static:-bundle=stdc++"
export BINDGEN_EXTRA_CLANG_ARGS_x86_64_pc_windows_gnu="--sysroot=/usr/x86_64-w64-mingw32"
cargo build --locked --release --target x86_64-pc-windows-gnu
```

The program is `target/x86_64-pc-windows-gnu/release/electrs.exe`.

## Run

```bash
./target/release/electrs --network main --db-dir ./db
```

| Network (`--network`) | fdcxd RPC | Electrum server | Cookie file |
| --- | --- | --- | --- |
| `main` | 127.0.0.1:3328 | 127.0.0.1:3332 | `~/.fdcx/.cookie` |
| `testnet` | 127.0.0.1:13328 | 127.0.0.1:13332 | `~/.fdcx/testnet3/.cookie` |
| `regtest` | 127.0.0.1:13445 | 127.0.0.1:13446 | `~/.fdcx/regtest/.cookie` |

With `--coin ltc`: Litecoin Core RPC 127.0.0.1:9332 and Electrum server 127.0.0.1:9336 on
`main`, 127.0.0.1:19332 and 127.0.0.1:19336 on `testnet`.

The WebSocket port has no default, `--electrum-ws-addr 127.0.0.1:<port>` turns it on.

The first start indexes the whole chain; the server answers once the index has caught up with the
node. All options: `electrs --help` and [doc/config.md](doc/config.md).

## License & provenance

MIT, inherited from electrs. Roman Zeyde's copyright stays in [LICENSE](LICENSE) next to ours.

- **[CHANGELOG.md](CHANGELOG.md)**: what this fork changes.
- **[RELEASE-NOTES.md](RELEASE-NOTES.md)**: upstream electrs history.
- **[SECURITY.md](SECURITY.md)**: reporting security issues.
- The index itself is the [bindex](https://github.com/romanz/bindex-rs) crate of the same author
  ([doc/schema.md](doc/schema.md)), kept in `bindex/` with our changes: limits of RocksDB's own
  log files, and the outpoint table for nodes without the spent outputs REST call (Litecoin).
