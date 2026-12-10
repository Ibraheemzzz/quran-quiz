# Quran Duel — live multiplayer room server

Cloudflare Worker `quran-duel` + one Durable Object (`QuranDuelRoom`, SQLite-backed)
per room. Free plan only: `new_sqlite_classes` migration, tag `v1`.

- Live URL: https://quran-duel.ibraheemodah006.workers.dev
- Files: `src/worker.js` (Worker + DO), `wrangler.toml`, `deploy.mjs`, `test-duel.mjs`

## Status (2026-12-10)

Deployed and tested live with 3 players: room creation, join by code, first
correct answer scores, wrong answer locks the player out, timer expiry reveals,
game over with final scores. All checks passed.

## Protocol (JSON over WebSocket at `/ws`)

Room codes: 4 random chars from `ABCDEFGHJKLMNPQRSTUVWXYZ23456789`
(no 0/O/1/I). Max 4 players, min 2 to start. Rooms expire after 2h idle.

| Direction | Message |
|---|---|
| Client → server | `{type:'create', name}` → `{type:'created', room, playerId, youAreHost:true}` |
| Client → server | `{type:'join', room, name}` → `{type:'joined', room, players, youAreHost}` + room broadcast |
| Client → server | `{type:'questions', questions:[...]}` host only; objects are opaque `{text, choices, correctIndex, meta}`, broadcast as-is |
| Client → server | `{type:'start', settings:{rounds, secondsPerQuestion}}` host only |
| Client → server | `{type:'answer', choice}` |
| Client → server | `{type:'leave'}` |
| Server → client | `{type:'room', room, players, status}` |
| Server → client | `{type:'question', index, total, q, deadline}` (deadline = server ms timestamp) |
| Server → client | `{type:'reveal', correctChoice, scores, scorers}` |
| Server → client | `{type:'gameOver', scores}` |
| Server → client | `{type:'error', message}` |

Join flow: open the socket at `/ws?room=CODE`. A bare `/ws` connection is for
creating a room; the Worker allocates an unused code and hands it to the DO,
which replies with it in `created`.

## Rules (DO is the authority)

- First correct answer per question scores 1 point; a later correct answer
  scores nothing but counts as answered.
- A wrong answer locks that player out for that question only and gets
  `{type:'error', message:'wrong answer'}`; duplicate/late answers get
  `{type:'error'}` and no point.
- A question ends when every connected player has answered or is locked out,
  or when the timer expires (enforced by a DO alarm at the deadline).
- After each question: `reveal`, 4s pause, auto-advance. After the last
  question: `gameOver`.
- If the host disconnects, the longest-connected remaining player becomes host.
- A disconnected player who rejoins with the same name takes their seat back
  (score kept).
- State is persisted to `ctx.storage` on every change and restored in the
  constructor; sockets use the WebSocket Hibernation API
  (`acceptWebSocket`, attachments, `webSocketMessage`/`webSocketClose`/`webSocketError`), so hibernation never loses a game.
- `Access-Control-Allow-Origin: *` on HTTP endpoints; WebSocket upgrades
  accepted from any origin.

## Deploy

```bash
node deploy.mjs   # uploads the script, enables workers.dev
curl https://quran-duel.ibraheemodah006.workers.dev/   # -> {"ok":true,"service":"quran-duel"}
node test-duel.mjs  # end-to-end test; writes test-transcript.txt
```
