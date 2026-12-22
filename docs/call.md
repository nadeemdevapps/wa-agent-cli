# call

Read when: placing an outbound WhatsApp voice call from the CLI.

`wacli call <number>` places a 1:1 WhatsApp voice call through the vendored
meowcaller voice stack (`internal/meowcaller`, MIT; see its `VENDORED.md`).
No microphone or speaker is attached, so no audio is sent or heard — this is
a ring/signaling test, not a conversation. For stored call history see
[calls](calls.md).

## Commands

```bash
wacli call <number> [--ring-seconds 20] [--hangup-on-answer=true]
```

- `<number>` is a phone number (common formatting ok) or a user/LID JID
  with a numeric user part and no device part. Groups, channels and your
  own number are rejected. Incoming calls are not engaged while the
  command runs.
- `--ring-seconds` (default 20, max 300): hang up if the peer has not
  answered yet.
- `--hangup-on-answer` (default true): hang up the moment the peer answers.
  With `=false` the call stays up (still silent) until the peer ends it, the
  global `--timeout` fires, or you interrupt with Ctrl+C — interrupting
  always hangs up first.
- The store lock is required, so stop `wacli sync --follow` first; the call
  is not delegated to a running sync.
- `--read-only` / `WACLI_READONLY=1` rejects the command.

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

With `--json`, each event is one NDJSON object on stdout with `event`
(`calling`, `state`, `peer_accept`, `hangup`, `ended`), `to`, `call_id`,
`ts` (epoch milliseconds), plus `state` on state events and
`outcome`/`reason` on the final `ended` event.

Outcomes: `answered` (peer picked up), `timeout` (no answer within
`--ring-seconds`), `ended` (peer rejected or hung up first; `reason` carries
WhatsApp's terminate reason when provided), `interrupted` (Ctrl+C, SIGTERM,
or `--timeout` before answer). Exit status is 0 for every outcome once the
call was placed, and non-zero only when the call could not be placed (not
authenticated, lock held, voice hook unavailable, network error).

## Examples

```bash
wacli call 1234567890
wacli call +1 234-567-890 --ring-seconds 30 --json
wacli call 1234567890 --hangup-on-answer=false
```
