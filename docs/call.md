# call

Read when: placing an outbound WhatsApp voice call from the CLI.

`wacli call <number>` places a 1:1 WhatsApp voice call through the vendored
meowcaller voice stack (`internal/meowcaller`, MIT; see its `VENDORED.md`).
No microphone or speaker is attached, so no audio is sent or heard — this is
a ring/signaling test, not a conversation. For stored call history see
[calls](calls.md).

## Commands

```bash
wacli call <number> [--ring-seconds 20] [--count 1] [--interval 1s] [--hangup-on-answer=true] [--stop-on-reply=true]
```

- `<number>` is a phone number (common formatting ok) or a user/LID JID
  with a numeric user part and no device part. Groups, channels and your
  own number are rejected. Incoming calls are not engaged while the
  command runs.
- `--ring-seconds` (default 20, max 300): hang up if the peer has not
  answered yet.
- `--count` (default 1, max 100): place this many calls in a row
  (missed-call loop), printing progress per call (`[2/5] ...` and a final
  `done: 5/5 calls completed`). `--interval` (default 1s, max 60s) pauses
  between calls. Ctrl+C hangs up the current call and stops the loop.
- `--stop-on-reply` (default true): stop the loop as soon as the peer
  sends any message. The current call is hung up immediately, no further
  calls are placed, and the run ends with outcome `reply_received` and a
  `stopped: peer replied, X/N calls completed` line. This also covers a
  reply that arrives between calls or while the request waits for the
  call slot in the sync process. Messages timestamped before the loop
  started (for example an offline backlog delivered on connect) do not
  stop it. Pass `--stop-on-reply=false` to ring the full `--count`
  regardless of replies.
- `--hangup-on-answer` (default true): hang up the moment the peer answers.
  With `=false` the call stays up (still silent) until the peer ends it, the
  global `--timeout` fires, or you interrupt with Ctrl+C — interrupting
  always hangs up first.
- `--read-only` / `WACLI_READONLY=1` rejects the command.

Repeated missed calls raise WhatsApp ban risk on an unofficial linked
device; keep counts and pace deliberate.

## Delegation to a running sync

If `wacli sync --follow` is running for the same store, the call is
delegated to that process over the local delegate socket (kind `call`),
the same transport sends use. The sync process hooks the meowcaller stack
into its whatsmeow client before connecting, so the call rings on the
already-live connection — no fresh connect (which takes several seconds),
no stopping sync, and message sync/alerts keep running during the call.
Events stream back live, so `--count` progress prints as each call happens.
Calls run on their own slot inside sync: a ringing call never blocks
delegated message sends, and only one call loop runs at a time (a second
`wacli call` queues until the first finishes or its `--timeout` expires,
in which case it is refused without ringing). Interrupting the caller
closes the delegation connection, which hangs up and stops the loop.

Restart `sync --follow` after upgrading: an older sync process rejects
delegated calls (`unsupported send kind "call"`) and the command tells you
to restart it. If the voice hook cannot install in the sync process, sync
logs a `call_delegation_unavailable` warning and keeps syncing; delegated
calls then fail with a clear error instead of breaking sync.

Without a running sync, the command takes the store lock and connects
itself (detached socket, so an interrupt can still send the hangup), which
adds a few seconds before the first ring. If another non-sync wacli
process holds the lock, the command fails on the lock as before.

The default command `--timeout` (5m) is extended automatically when a
`--count` loop needs longer; an explicit `--timeout` is always respected
and bounds queueing plus ringing.

## Output

Human mode prints one line per state change, then a final outcome line:

```text
calling 1234567890@s.whatsapp.net (call ABC123)
state: calling
state: ringing
peer answered
hanging up (peer answered)
state: ended
ended: outcome=answered reason=
```

With `--count > 1` each line is prefixed `[i/N]` and a summary line ends
the run. With `--json`, each event is one NDJSON object on stdout with
`event` (`calling`, `state`, `peer_accept`, `hangup`, `ended`, plus
`interrupted`/`stopped`/`summary` for loops), `to`, `call_id`, `index`, `total`,
`ts` (epoch milliseconds), plus `state` on state events and
`outcome`/`reason` on each `ended` event.

Outcomes: `answered` (peer picked up), `timeout` (no answer within
`--ring-seconds`), `ended` (peer rejected or hung up first; `reason` carries
WhatsApp's terminate reason when provided), `interrupted` (Ctrl+C, SIGTERM,
or `--timeout` before answer), `reply_received` (the peer sent a message
and `--stop-on-reply` hung up and stopped the loop). Exit status is 0 for every outcome once a
call was placed, and non-zero only when no call could be placed (not
authenticated, lock held by a non-sync process, voice hook unavailable,
network error) or a later call in a `--count` loop fails to place.

## Examples

```bash
wacli call 1234567890
wacli call +1 234-567-890 --ring-seconds 30 --json
wacli call 1234567890 --hangup-on-answer=false
wacli call 1234567890 --ring-seconds 6 --count 5 --interval 2s
wacli call 1234567890 --ring-seconds 6 --count 20 --stop-on-reply=false
```
