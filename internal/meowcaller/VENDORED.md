# Vendored: meowcaller

Source: https://github.com/purpshell/meowcaller at commit 59cb690
("Merge pull request #73 from purpshell/fix/voip-matrix-fixes"), MIT
licensed; see LICENSE in this directory (kept verbatim).

Vendored 2026-12-23 to add outbound WhatsApp voice calling to wacli.
Only the library packages are included (root, diag, mlow, relay, rtp,
signaling, srtp, stun, util, internal/e2ehook); upstream tests, examples,
e2e harness, audio/malgo and diag extension assets are not vendored.

Local changes vs upstream:
- Import paths rewritten: `github.com/purpshell/meowcaller` ->
  `github.com/openclaw/wacli/internal/meowcaller`, and
  `github.com/polymorfa/hypermeow` (a whatsmeow fork upstream targets) ->
  `go.mau.fi/whatsmeow` (the whatsmeow wacli already uses). This rewrite
  applies to Go import paths only: "Source of truth" comment URLs keep
  pointing at the upstream repositories they cite
  (`github.com/purpshell/meowcaller`, `github.com/oxidezap/whatsapp-rust`,
  `github.com/tulir/whatsmeow`, `github.com/JotaDev66/WaCalls`), not at
  this fork.
- Any further compile fixes against upstream whatsmeow are noted here.
- `devices.go` (local addition): outbound 1:1 calls fall back to
  phone-JID device discovery when the LID-keyed `GetUserDevices` query
  returns empty (observed on WhatsApp Business numbers), refreshing the
  LID mapping via usync first. Group-call device discovery still uses
  the upstream LID-only path.

Note: meowcaller reaches whatsmeow internals via `DangerousInternals()`
and a reflection hook on the unexported `nodeHandlers` map (engine.go,
installCallAckHook). `Client.HookError()` reports if that hook fails after
a whatsmeow update; `wacli call` checks it before connecting.
