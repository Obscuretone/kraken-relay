# Kraken gateway and web client

**Developer alpha · v0.1.0-alpha.2 · Use at your own risk.** Use one test account, disposable data and a private network. Kraken can run commands and change files. Keep production systems and credentials out of this test.

[Owner and setup](https://github.com/Obscuretone/kraken-server/tree/v0.1.0-alpha.2) · [Mac app](https://github.com/Obscuretone/kraken-mac/tree/v0.1.0-alpha.2) · [Gateway and web](https://github.com/Obscuretone/kraken-relay/tree/v0.1.0-alpha.2) · [iPhone app](https://github.com/Obscuretone/kraken-iphone/tree/v0.1.0-alpha.2)

This repository builds `kraken-sync-dev`, the trusted gateway, and includes the browser client and private HTTPS edge templates. The `engine` submodule uses the same server commit as the Mac. The executable name is historical. Run it through the matched `kraken-link` tool so the intended authentication and state settings are applied.

## Connect a phone or browser

Run the gateway and nginx on one private Linux host you control. They share a restricted local Unix socket and can read chat data. The gateway needs a direct private route to the paired owner over pinned TLS. Never expose the development key mode, the private sockets or a raw provider endpoint to the internet.

1. [Build all four sources](https://github.com/Obscuretone/kraken-server/tree/v0.1.0-alpha.2) or unpack the matching combined source asset and build the local kit. The build packages static assets without downloading JavaScript from a CDN.
2. [Pair this gateway](https://github.com/Obscuretone/kraken-server/blob/v0.1.0-alpha.2/linking/guides/START-HERE.md#5-pair-a-gateway-or-a-terminal-client) with a new invitation and independently verified certificate fingerprint.
3. Follow [Gateway setup](https://github.com/Obscuretone/kraken-server/blob/v0.1.0-alpha.2/linking/guides/GATEWAY.md) for the exact OIDC claims, HTTPS site, local gateway socket and per-device approval commands. Use the default read-only history route first. Protect the generated tree. It contains a private proxy secret.
4. Confirm that an unexpected device is refused, a trusted device can read the test chat and [a disowned device](https://github.com/Obscuretone/kraken-server/blob/v0.1.0-alpha.2/linking/guides/RECOVERY.md) cannot reconnect. Approve each browser profile and phone separately.

The browser renews an active socket every six seconds, including when idle. A suspended page may reconnect on wake. Approval survives ordinary idle time. The default short sign-in and optional renewal have [separate settings](https://github.com/Obscuretone/kraken-server/blob/v0.1.0-alpha.2/linking/guides/GATEWAY.md#idle-time-sleep-and-account-expiry).

## Check the client

With a recursive clone and a recent Node.js release, run these checks in this repository. They need no browser, credentials or listener. The Rust command runs only the authentication unit tests.

~~~sh
node tests/codec.mjs
node tests/enrollment.mjs
node tests/lease-schedule.mjs
cargo test --locked --bin kraken-sync-dev sync_auth::tests
~~~

## Reproduce the static dependencies

The generated Protobuf codec and Markdown library are checked in. The build was prepared with Node 26 and npm 11. To compare the generated files and third-party notices with the lockfile, run the following from the repository root.

~~~sh
cd tools/wire
npm ci --ignore-scripts
python3 build.py
npm audit
~~~

Use `python3 build.py --write` only for a reviewed regeneration. Check the protocol fixtures and [license notices](THIRD_PARTY_NOTICES.md). The CLI dependency override selects a maintained version of glob. Reassess it when upgrading the generator.

The optional `tests/idle-lease.mjs` starts a disposable local gateway. It needs a machine authorized to open loopback listeners. See the server release guide before running integration tests. Static timing checks alone cannot establish real mobile wake or issuer behavior.

## Rights and reporting

Read [NOTICE.md](NOTICE.md) and [SECURITY.md](SECURITY.md) before use. Do not post chat content, credentials, private folders, pairing codes or screen recordings of sign-in in public issues.
