# WhatsApp send — typing indicator pipeline

Jab Muse owner ki taraf se WhatsApp reply bheje to seedha
`wacli send text` NAHI chalana — ye wrapper chalana hai, taake sequence
insaan jaisa lage:

```
seen (mark-read --receipts) -> chhota pause -> typing indicator
-> message lambai ke hisaab se wait -> message send -> typing paused
```

Multiple bubbles hon to har bubble se pehle alag typing indicator aata hai.

**Ye auto-reply nahi hai.** Sirf tab chalao jab owner reply bhejne ka kahe —
personal chats (Close Contact samait) mein bhi yehi rule hai. Alert listener is
se bilkul alag hai, wo kabhi reply nahi bhejta.

## Use

```bash
# ek ya zyada bubbles
scripts/whatsapp-send/whatsapp-send.py --to 1234567890 \
  --message "ok ge" --message "kal bata deta hu"

# stdin se, ek line = ek bubble
printf 'pehla bubble\ndoosra bubble\n' | \
  scripts/whatsapp-send/whatsapp-send.py --to 1234567890 --stdin-lines

# quote-reply (sirf pehle bubble par lagta hai)
scripts/whatsapp-send/whatsapp-send.py --to 1234567890 \
  --reply-to MSG_ID --message "is ka jawab ye hai"

# dry-run: commands + typing durations print, kuch bheja nahi jata
scripts/whatsapp-send/whatsapp-send.py --to 1234567890 --message "test" --dry-run
```

## Rules / notes

- `--to` phone number ya JID rakho: `presence typing/paused` naam nahi
  leta. `--to` naam ho to `--presence-to` mein phone/JID alag do.
- Typing duration: `1.2s + lambai/12 chars-per-sec`, ±20% jitter,
  **12s cap** (`--min-typing`, `--max-typing`, `--chars-per-sec` se badlo).
  8s se lamba ho to typing indicator refresh hota hai.
- Seen ke baad ~1s ka parhne wala pause (`--seen-pause`), bubbles ke
  darmiyan ~0.7s gap (`--bubble-gap`). Pehle se seen ho to `--no-seen`.
- Failure policy: seen/typing/paused fail ho to warning ke saath message
  phir bhi jata hai; `--strict` par send se pehle ruk jata hai. Send fail
  ho to paused bhej kar ruk jata hai, baaki bubbles nahi jate.
- Binary: `$WACLI_BIN`, warna PATH par `wacli`, warna fork ke paas wali
  `wacli-call-test` / `dist/wacli`. `--store`/`--account` passthrough hai.
  Sync daemon chal raha ho to teeno commands (mark-read, presence, send)
  usi ko delegate hote hain — daemon band karne ki zaroorat nahi.
- Group JID par typing try hota hai lekin live verify nahi hua; fail ho
  to warning ke saath message chala jata hai.
- `--json` aakhir mein summary deta hai (har step ok/fail + message IDs).

## Test

```bash
cd scripts/whatsapp-send && python3 -m unittest test_whatsapp_send -v
```

Simulated runner se sequence verify hota hai (seen → typing → send →
paused, har bubble par typing, failure cases, duration cap) — koi asal
WhatsApp call nahi hoti.
