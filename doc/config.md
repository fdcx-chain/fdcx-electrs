## Configuration

### fdcxd

The REST interface must be **enabled** (`rest=1`): blocks and transactions are read over it.

Pruning must be **disabled** (`prune=0`, the default). `txindex` is allowed but not needed.

The recommended login is the cookie file of `fdcxd`. It works without any setting when both run
under the same user with the default folders; otherwise point `cookie_file` at it (the user of
electrs needs read access) or use `auth` (below).

electrs waits for `fdcxd` to finish syncing; it answers only after that and after its own index
has caught up.

Example (same user, default folders):

```bash
$ fdcxd -server=1 -rest=1 -prune=0
```

### Litecoin Core

`coin` takes the ticker of the chain, `fdcx` (default) or `ltc`. With `coin = "ltc"` electrs
indexes the Litecoin chain from Litecoin Core (for the FDCX swaps). It needs in `litecoin.conf`:

```
server=1
rest=1
rpcserialversion=1
```

`rpcserialversion=1` makes Litecoin Core give blocks and transactions without MWEB data, in the
form electrs reads; without it the first start stops with an error that says so. Pruning must be
disabled, `txindex` is not needed. Litecoin Core has no REST call for the spent outputs of a block,
so electrs keeps its own table of unspent outputs (and of the outputs spent in the last 1000
blocks, for a reorg) and reads whole blocks.

Defaults with `coin = "ltc"`: RPC 9332 mainnet and 19332 testnet, Electrum server 9336 and
19336, cookie file in `testnet4` of `daemon_dir` on testnet (Litecoin's folder name). The index
goes into its own folder in `db_dir` (`ltc-main` for mainnet, `ltc-testnet` for testnet).
`daemon_dir` defaults to `~/.fdcx` for both coins; set `daemon_dir`, `cookie_file` or `auth` for
Litecoin Core.

### electrs

**Note:** `electrs --help` always has the current list of options.

electrs is configured by command line, environment variables and configuration files, or a mix of
them. A configuration file is easier to manage for anything but a quick test, and it is the only
place for a password (`auth`).

**Important:** `db_dir` must be an empty directory or one used by electrs before. Its content is
**internal to electrs**; changing anything in it by hand can break the index.

#### Configuration files and priorities

The TOML files ([an example here](config_example.toml)) are read from lowest to highest priority:
`/etc/electrs/config.toml`, `~/.electrs/config.toml`, `./electrs.toml`. A missing file is skipped;
any other error, such as no permission to read it, stops electrs with an error.

Options of a higher-priority file override those of a lower one. `--skip-default-conf-files` skips
all three (useful for protected systemd services).

**Environment variables** override the files, and **arguments** override everything else.

The special arguments `--conf` (one file) and `--conf-dir` (all files of a folder) override
**everything** set before them, **including arguments** given before them. Put them at the start of
the command line to avoid surprises.

**Naming**

Each argument has an **environment variable** of the same name with the `ELECTRS_` prefix, upper
case and underscores instead of hyphens (`ELECTRS_ELECTRUM_RPC_ADDR` for `--electrum-rpc-addr`),
and a config file option with underscores instead of hyphens (`electrum_rpc_addr`). Flags take
`true` in a file (`timestamp = true`).

**Authentication**

Config files also take `auth = "USER:PASSWORD"` for a user of `fdcxd` (`-rpcauth` or
`-rpcuser`/`-rpcpassword` there). It is not available on the command line or in environment
variables, where other programs could read it. `auth` is the login itself, `cookie_file` is the
path of a file that holds it.

Without `auth`, electrs reads the cookie file of `fdcxd`: `~/.fdcx/.cookie`, on testnet
`~/.fdcx/testnet3/.cookie`, on regtest `~/.fdcx/regtest/.cookie` (`daemon_dir` changes `~/.fdcx`).

### Listening address

electrs listens on `127.0.0.1` by default (port 3332 mainnet, 13332 testnet, 13446 regtest), so
only programs on the same machine reach it, such as the explorer. Keep it that way: it is not made
for public use. Programs on other machines reach it through a tunnel or through a service in front
of it that adds its own limits.

### WebSocket

`electrum_ws_addr = "127.0.0.1:<port>"` opens a second port for web wallets: each WebSocket message
is one Electrum request, each answer and notification one text message back. It speaks plain
WebSocket (`ws://`), so a proxy in front of it does the TLS and passes the upgrade on (Caddy
`reverse_proxy`, IIS with Application Request Routing). Limits of that port: 100 clients at a
time (more get `503`), the opening request within 10 seconds and at most 8 KB, a message at most
1 MB (close code `1009`), a client that sends nothing for 10 minutes is closed. Requests and
answers have the same limits as on the Electrum port. The proxy decides how many connections one
address gets.

### Sample systemd unit

```ini
[Unit]
Description=FDCX Electrum server (electrs)
After=fdcxd.service

[Service]
WorkingDirectory=<path>/electrs
ExecStart=<path>/electrs/target/release/electrs --network main --log-filters INFO --db-dir ./db
User=<user>
Group=<user>
Type=simple
KillMode=process
TimeoutSec=60
Restart=always
RestartSec=60

Environment="RUST_BACKTRACE=1"

# Hardening measures
PrivateTmp=true
ProtectSystem=full
NoNewPrivileges=true
MemoryDenyWriteExecute=true

[Install]
WantedBy=multi-user.target
```
