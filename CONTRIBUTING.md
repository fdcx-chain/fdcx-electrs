# Contributing to fdcx-electrs

Bug reports and pull requests are welcome at
[github.com/fdcx-chain/fdcx-electrs](https://github.com/fdcx-chain/fdcx-electrs).

- A bug report says what you ran (command line or config), what you expected and what happened,
  with the log lines around it (`--log-filters DEBUG` gives more).
- A pull request does one thing and keeps the diff easy to read: no formatting changes or moved
  code mixed with real changes. It builds with `cargo build --locked --release`, passes
  `cargo test` and is formatted with `cargo fmt`.
- A change that is not about FDCX (a fix in the indexing or the Electrum protocol) belongs to
  upstream [electrs](https://github.com/romanz/electrs) first; it comes here with the next merge.

Security issues are not reported here, see [SECURITY.md](SECURITY.md).
