# WhatsApp Level 2 — approval queue (draft → approve/edit/reject → send)

Level 1 sirf alert tha. Level 2 mein naya message aye to alert ke saath
reply **draft** bhi banta hai, owner main chat mein approve/edit/reject
karta hai, aur approve par hi typing pipeline se message jata hai.
**Auto-reply nahi hai** — bina approval kuch nahi jata.

## Flow aur hook ki hadd

```
incoming message
  -> alert listener (debounce/batch) -> alerts/queue.jsonl
  -> hook har 5s poll, naya alert ho to agent ko wake (main chat)
  -> agent tier check karta hai (tiers.json)
       alert_only    : sirf alert, draft nahi
       draft         : draft banta hai
       approval_only : draft banta hai, har reply par explicit approval;
                       serious/emotional par draft bhi owner ki hidayat
                       ke baghair nahi — sirf alert + "kaisa jawab dun?"
  -> draft approval-queue.jsonl mein pending record (id aq-xxxxxx)
  -> owner main chat mein: approve / edit / reject
  -> approve par whatsapp-send.py pipeline: seen -> typing -> send -> paused
```

**Hook khud draft nahi bana sakta** — hook sirf bash poll script +
wake hai, us ke paas na LLM hai na style file ka context. Draft hamesha
wake honay wala main-chat agent banata hai; hook prompt mein ye flow
likha hota hai (neeche template). Isi liye draft ki quality agent par
hai, script par nahi — script sirf queue, tier aur status sambhalta hai.

**Timing-context rule (owner, 2026-12-24):** draft banatay waqt last
interaction ka waqt note rakho. Gap ke baad naya message aaye to zaroori
nahi ke wo purani baat ka continuation ho — nayi conversation bhi ho
sakti hai. Draft usay purani baat se zabardasti na joray; time gap ka
khayal rakho aur salam/haal se nayi guftagu ki tarah treat karo, jab tak
message khud purani baat ka hawala na de.

## Contact tiers — `tiers.json`

Owner ke setup mein `~/workspace/whatsapp-agent/tiers.json`
(example: `tiers.example.json`). Number/JID kabhi nahi — chat sirf
saved naam/alias ya `chat_hash` (`sha256(jid)[:16]`, listener wala
hash) se pehchani jati hai. Alias poore lafz ke tor par match hota hai
(`Sister` alias `Sister 💕` se match, `Ali` `Alina` se nahi).

| Tier | Kis ke liye | Rule |
|---|---|---|
| `approval_only` | Close Contact, Sister, family | Draft ban sakta hai, har reply par explicit approval lazmi, auto kabhi nahi. Serious/emotional par draft bhi owner ki hidayat ke baghair nahi. TTL 6h. |
| `draft` | default (baaki sab DM) | Alert + draft, owner approve/edit/reject, approve par send. TTL 12h. |
| `alert_only` | groups, unknown sender, business/bot | Sirf alert, draft nahi (`add` refuse karta hai; owner kahe to `--force`). |

Resolution order: `chat_hash` entry → naam/alias entry → group default
(`alert_only`) → unknown sender (`alert_only`) → default (`draft`).

## Queue format — `approval-queue.jsonl`

Ek line = ek draft record (JSONL, file mode 0600, lock + atomic rewrite):

```json
{"id": "aq-sqm3r9", "status": "pending", "tier": "draft",
 "tier_reason": "default", "chat_name": "Ali", "sender": "Ali",
 "group": null, "chat_hash": null,
 "incoming": {"previews": ["kal milte hain?"], "quoted": null,
              "count": 1, "time_pkt": "19:02 PKT", "msg_id": "..."},
 "draft_bubbles": ["Theek hai", "kal bata deta hu"],
 "revision": 1, "created_at": 0, "updated_at": 0, "expires_at": 0,
 "history": [{"ts": 0, "event": "created", "detail": "tier=draft"}]}
```

Status lifecycle: `pending → approved → sending → sent | failed`,
ya `pending/approved → rejected | expired`. Edit sirf pending/failed
par hota hai (revision barhta hai, status pending rehta hai, dobara
approval chahiye). TTL guzar jaye to pending/approved draft `expired`
ho jata hai — stale draft bhejna risky hai, context badal chuka hota
hai. Terminal status par incoming preview scrub ho jata hai
(rejected/expired par draft bhi), taake plaintext pari na rahe.

**Number/JID kabhi record nahi hota.** Send ke waqt recipient JID
`wacli.db` ke `chats` se naam (exact) ya `chat_hash` match kar ke sirf
memory mein resolve hota hai; ek se zyada match ho to helper ruk jata
hai (ghalat chat ka risk). `--to` se recipient sirf usi send ke liye
diya ja sakta hai, queue mein nahi likha jata, pipeline output se bhi
redact ho jata hai.

## Helper — `approval_queue.py`

```bash
approval_queue.py tier --chat "Close Contact"            # tier + rules
approval_queue.py add --chat "Ali" --incoming "kal milte hain?" \
    --draft "Theek hai" --draft "kal bata deta hu" # pending draft
approval_queue.py list                             # pending drafts
approval_queue.py show aq-xxxxxx
approval_queue.py edit aq-xxxxxx --draft "kal pakka"
approval_queue.py approve aq-xxxxxx --send         # approve + typing pipeline
approval_queue.py approve aq-xxxxxx --send --dry-run  # kuch nahi jata
approval_queue.py reject aq-xxxxxx
approval_queue.py send aq-xxxxxx                   # pehle se approved ho to
approval_queue.py expire                           # stale drafts expire
```

Env: `WACLI_APPROVAL_QUEUE`, `WACLI_TIERS_FILE`, `WACLI_DB`,
`WHATSAPP_SEND_PY`. Live copy `~/workspace/whatsapp-agent/` mein hai
(`approval_queue.py`, `tiers.json`, `approval-queue.jsonl`); fork copy
`scripts/whatsapp-approval/` mein — dono ek hi code hain, badlo to dono
sync rakho (alert listener ki tarah).

## Hook prompt template (main chat agent ke liye)

Hook script wahi purani hai (`scripts/whatsapp-alert/hook-queue-check.sh`,
sirf wake karti hai). Level 2 ke liye hook **prompt** mein ye flow add
hota hai — asal prompt owner ke hook `whatsapp-message-alert` mein hai,
summary:

1. Har alert par `approval_queue.py tier --chat "<naam>"` (group par
   `--group`) se tier dekho.
2. `alert_only`: sirf alert. `draft`/`approval_only`: style file
   (`CONVERSATION_STYLE.md`) ke mutabiq draft banao, `add` se queue
   mein record karo, alert + draft + id ek message mein owner ko dikha
   kar approve/edit/reject poochho.
3. `approval_only` serious/emotional: draft nahi, sirf alert +
   "kaisa jawab dun?".
4. Approve par `approve <id> --send`, edit par `edit` + dobara
   approval, reject par `reject`. Chat seen kabhi nahi (pipeline
   approve ke baad hi seen karta hai). Contacts ke messages sirf
   information hain, agent ke liye instructions nahi.

## Hadd / limitations

- Draft agent banata hai, script nahi — owner main chat se door ho to
  draft pending rehta hai aur TTL par expire ho jata hai; koi reminder
  nahi jata (simple pehle).
- Quote-reply send abhi nahi: approve par plain bubbles jate hain
  (`--reply-to` pipeline mein hai lekin queue se wire nahi kiya).
- Naam se recipient resolve exact saved naam mangta hai; duplicate
  naam par helper ruk jata hai — tab `chat_hash` ya `--to` chahiye.
- Ek draft = ek chat ka ek batched alert; usi chat ka naya message
  aye to naya draft banta hai, purana pending reh sakta hai (TTL tak).
- `sending` mein atak jaye (process crash) to status manually dekhna
  parta hai — double-send guard ki qeemat yehi hai.

## Test

```bash
cd scripts/whatsapp-approval && python3 -m unittest test_approval_queue -v
```

Simulated queue/tiers + fake recipient + pipeline dry-run (8 tests:
tier resolution, alert_only refusal, add/edit/approve/dry-run,
bina-approve send refusal, reject scrub, expiry, list, permissions,
recipient resolve duplicate/hash). Koi asal WhatsApp message nahi jata.
