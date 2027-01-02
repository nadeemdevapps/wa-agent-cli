# wa-agent-cli — WhatsApp agent from your terminal

![wacli banner](docs/assets/readme-banner.jpg)

[![CI](https://img.shields.io/github/actions/workflow/status/nadeemdevapps/wa-agent-cli/ci.yml?branch=main&style=flat-square&label=ci)](https://github.com/nadeemdevapps/wa-agent-cli/actions/workflows/ci.yml)
[![Platforms](https://img.shields.io/badge/platforms-macOS%20%7C%20Linux%20%7C%20Windows-blue?style=flat-square)](https://github.com/openclaw/wacli/releases/latest)
[![License](https://img.shields.io/github/license/nadeemdevapps/wa-agent-cli?style=flat-square)](LICENSE)
[![Homebrew](https://img.shields.io/badge/Homebrew-openclaw%2Ftap-orange?style=flat-square)](https://github.com/openclaw/homebrew-tap)
[![Docs](https://img.shields.io/badge/docs-wacli.sh-blue?style=flat-square)](https://wacli.sh)

`wacli` is a scriptable WhatsApp client for people and tools that work from the command line. It pairs as a linked device, mirrors messages into a local SQLite store, and supports search, sending, and chat management.

> `wacli` uses the WhatsApp Web protocol through [`whatsmeow`](https://github.com/tulir/whatsmeow). It is not affiliated with WhatsApp or Meta.

## About this project

`wa-agent-cli` is an independent project built on
[openclaw/wacli](https://github.com/openclaw/wacli) (MIT licensed; all
upstream credit belongs to its authors). It adds, in the CLI and in
`scripts/`:

- **Outbound missed-call loop** — `wacli call <number> --count N`
  places 1:1 voice-call signaling (ring, then hang up; no audio),
  delegated to the running sync daemon so ringing never blocks
  message sync. The loop **stops by itself as soon as the peer sends
  any message** (`--stop-on-reply`, on by default): the current call
  is hung up and no further calls are placed. See
  [docs/call.md](docs/call.md).
- **Batch send** — `wacli send batch` sends many messages to one
  chat in a single session with pacing and end validation.
- **`wacli chats delete`** — deletes a chat on the phone and all
  linked devices, not just locally.
- **Message edit** — edit your own sent messages from the CLI,
  delegated to the running sync daemon.
- **Sync reliability supervisor** (`scripts/whatsapp-daemon/`) —
  keeps `sync --follow` connected, restarts it on sustained
  disconnect/stale state, systemd unit included.
- **Alert listener** (`scripts/whatsapp-alert/`) — watches the
  local DB for incoming messages and queues debounced alerts
  (DMs, group @mentions/quote-replies, session revoke) for an
  agent hook; no auto-reply, chat is not marked seen.
- **Draft-and-approval queue** (`scripts/whatsapp-approval/`) —
  per-contact tiers (`approval_only` / `draft` / `alert_only`,
  exact saved-name matching, default `alert_only`), drafts that
  send only after explicit owner approval through a seen → typing
  → send pipeline, and an observe/reply live handling window.
- **Dashboard decision listener** — a localhost, token-authenticated
  endpoint that applies approve/edit/reject decisions from an
  external dashboard UI.

Full detail: [docs/fork-features.md](docs/fork-features.md) and each
`scripts/*/` README.

**Not included:** any dashboard web UI, contact/style files, tiers
configuration (only `scripts/whatsapp-approval/tiers.example.json`),
or session/message data. You bring your own agent, dashboard and
configuration.

> **Ban risk:** this is an unofficial linked-device client. WhatsApp
> can restrict or ban accounts that use unofficial clients, and
> repeated missed calls or message bursts increase that risk. Use
> it only on your own account, at your own risk. Not affiliated
> with WhatsApp or Meta.

### Minimal setup

Prerequisites: Go 1.27 or newer and a C compiler (gcc/clang). The
binary is still called `wacli`.

```sh
git clone https://github.com/nadeemdevapps/wa-agent-cli.git
cd wa-agent-cli
CGO_ENABLED=1 CGO_CFLAGS="-Wno-error=missing-braces" \
  go build -tags sqlite_fts5 -o wacli ./cmd/wacli
./wacli auth                 # pair as a linked device (QR or phone code)
./wacli sync --follow        # keep the local store current; leave running
```

In a second terminal, verify and try the basics:

```sh
./wacli doctor
./wacli --json messages list --limit 5
./wacli send text --to +15551234567 --message "hello"
./wacli call +15551234567 --ring-seconds 6 --count 5   # missed-call loop, stops on reply
```

While `sync --follow` runs, sends, edits, deletes and calls delegate
to its live connection automatically. Keep the phone's WhatsApp
opening at least every 14 days or the linked device is dropped.
Session files in the store directory are equivalent to your account
login: never commit, share or back them up to shared folders.

### Agent helpers (optional)

For the agent helpers, copy
`scripts/whatsapp-approval/tiers.example.json` to
`~/.local/state/whatsapp-agent/tiers.json` and edit the exact saved
names. For a close contact whose saved name changes often, put the
chat fingerprint (`chat_hash`, a one-way hash of the chat ID — the
number itself is never recorded) in their tier entry so the tier
survives renames; see `scripts/whatsapp-approval/README.md`.
`WACLI_ALERT_IMPORTANT_NAMES` (comma-separated exact saved names;
empty by default) remains as a fallback. Then
install the systemd units with the `install-*.sh` scripts under
`scripts/` (they render paths for your machine; state lives in
`$WHATSAPP_AGENT_STATE_DIR`, default `~/.local/state/whatsapp-agent`,
overridable per file via the env vars documented in each README).

The upstream README follows; note its install instructions
(Homebrew, releases) install upstream wacli, not wa-agent-cli.

### Where to read more

| Doc | What it covers |
| --- | --- |
| [docs/fork-features.md](docs/fork-features.md) | Every wa-agent-cli feature in detail |
| [docs/call.md](docs/call.md) | Missed-call loop, `--stop-on-reply`, delegation |
| [docs/quickstart.md](docs/quickstart.md) | Pairing, accounts, first commands |
| [docs/sync.md](docs/sync.md) | Sync daemon, storage, webhooks |
| [docs/send.md](docs/send.md) | Sending, batch send, media |
| [scripts/whatsapp-alert/README.md](scripts/whatsapp-alert/README.md) | Alert listener setup |
| [scripts/whatsapp-approval/README.md](scripts/whatsapp-approval/README.md) | Draft-and-approval queue, live window |

## Install

Homebrew on macOS or Linux:

```sh
brew install openclaw/tap/wacli
```

Prebuilt archives for macOS, Linux, and Windows are available from [GitHub Releases](https://github.com/openclaw/wacli/releases/latest). Official macOS binaries require macOS 15 (Sequoia) or newer.

To build from source, install Go 1.27.0 or newer and a C compiler, then run:

```sh
CGO_ENABLED=1 CGO_CFLAGS="-Wno-error=missing-braces" \
  go install -tags sqlite_fts5 github.com/openclaw/wacli/cmd/wacli@latest
```

See the [installation guide](docs/install.md) for release archives, Docker, and platform-specific build requirements.

## Quick start

Pair the CLI by scanning the terminal QR code from WhatsApp's **Linked devices** screen. `auth` performs the first sync after pairing.

```sh
wacli auth
wacli messages search "meeting"
wacli send text --to +15551234567 --message "hello"
```

Sending requires a recipient you are allowed to contact. Recipients can be phone numbers, WhatsApp JIDs, or synced contact, group, and chat names.

The [quickstart](docs/quickstart.md) covers phone-number pairing, named accounts, media, and diagnostics.

## Keep messages in sync

Run a continuous sync to keep the local store current:

```sh
wacli sync --follow
```

`wacli` keeps the WhatsApp session and its own searchable message index in separate SQLite databases. Search reads the local index, so it works without a live WhatsApp connection:

```sh
wacli messages search "invoice" --has-media
wacli --json messages list --limit 20
```

WhatsApp Web provides history on a best-effort basis. Use [`history coverage`](docs/history.md) to inspect what is available locally before requesting older messages from the primary phone.

## Use wacli from scripts

Human-readable tables are the default. Use `--json` for one-shot commands and `--events` for NDJSON lifecycle events from long-running commands. Progress and errors stay on stderr.

Use `--read-only` or `WACLI_READONLY=1` when an integration must not change WhatsApp or the local store:

```sh
wacli --read-only --json messages search "invoice"
WACLI_READONLY=1 wacli --json doctor
```

Write commands take a per-store lock. After a `sync --follow` process finishes startup, supported send commands, `messages pin`, deletion for everyone of stored messages (`messages delete` and `messages revoke`), the `chats` state commands (`mark-read`, `archive`, `pin`, `mute`, and their inverses), `contacts check`, `contacts save`, `groups create`, `groups invite link get`/`revoke`, and `groups info` are delegated to it while it owns that lock. See [companion integrations](docs/integrations.md) for webhooks and safe read-only SQLite access.

## Commands

| Area | What it covers |
| --- | --- |
| [`auth`](docs/auth.md), [`accounts`](docs/accounts.md) | Pair a linked device and manage isolated account stores. |
| [`sync`](docs/sync.md), [`history`](docs/history.md) | Mirror new events and request older per-chat history. |
| [`messages`](docs/messages.md), [`calls`](docs/calls.md) | Search, inspect, export, and manage local records. |
| [`send`](docs/send.md), [`media`](docs/media.md) | Send text and files or download synced media. |
| [`contacts`](docs/contacts.md), [`chats`](docs/chats.md) | Find people and manage local or remote chat state. |
| [`groups`](docs/groups.md), [`channels`](docs/channels.md) | Inspect and manage groups, communities, and channels. |
| [`profile`](docs/profile.md), [`presence`](docs/presence.md) | Manage profile details and chat presence. |
| [`store`](docs/store.md), [`doctor`](docs/doctor.md) | Inspect local storage and diagnose the setup. |

The complete documentation is at [wacli.sh](https://wacli.sh), or run `wacli help <command>` for the installed command reference.

## Configuration

The default store is `~/.local/state/wacli` on Linux and `~/.wacli` elsewhere. Override it with `--store DIR` or `WACLI_STORE_DIR`; use named accounts when each WhatsApp identity needs its own session, database, and lock.

```sh
wacli accounts add work
wacli --account work sync --follow
```

See [accounts](docs/accounts.md) for store selection and [sync](docs/sync.md) for storage limits, media downloads, webhooks, and presence behavior.

## Development

Development uses the Go 1.27.5 toolchain selected by `go.mod`, Node.js 24 or newer, pnpm, cgo, and a C compiler. The source minimum remains Go 1.27.0.

```sh
pnpm install --frozen-lockfile
pnpm format:check && pnpm lint && pnpm lint:deadcode && pnpm test && pnpm build && pnpm docs:site && git diff --check
```

## Credits

Heavily inspired by [`whatsapp-cli`](https://github.com/vicentereig/whatsapp-cli) by Vicente Reig.

## Maintainers

- Created by [@steipete](https://github.com/steipete)
- Currently maintained by [@dinakars777](https://github.com/dinakars777)

## License

[MIT](LICENSE).
