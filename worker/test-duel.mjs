// End-to-end test for the deployed quran-duel Worker.
// Three WebSocket clients (A host, B, C) + one bad-room join.
// Run:  node test-duel.mjs [base-url]
//   base-url defaults to https://quran-duel.ibraheemodah006.workers.dev
// Writes a transcript to test-transcript.txt in this directory.

import { writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const BASE = process.argv[2] || 'https://quran-duel.ibraheemodah006.workers.dev';
const WS_BASE = BASE.replace(/^http/, 'ws');
const LOG = [];
const t0 = Date.now();
function log(step, ok, detail = '') {
  const line = `[${((Date.now() - t0) / 1000).toFixed(1)}s] ${ok ? 'PASS' : 'FAIL'} ${step}${detail ? ' — ' + detail : ''}`;
  LOG.push(line);
  console.log(line);
  if (!ok) process.exitCode = 1;
}
function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function makeClient(label, url) {
  const ws = new WebSocket(url);
  const seen = [];
  const waiters = [];
  ws.addEventListener('message', (ev) => {
    let msg;
    try {
      msg = JSON.parse(ev.data);
    } catch {
      return;
    }
    seen.push(msg);
    for (let i = waiters.length - 1; i >= 0; i--) {
      if (waiters[i].pred(msg)) {
        waiters[i].resolve(msg);
        waiters.splice(i, 1);
      }
    }
  });
  return {
    label,
    ws,
    seen,
    send: (o) => ws.send(JSON.stringify(o)),
    waitFor: (pred, timeoutMs = 15000) =>
      new Promise((resolve, reject) => {
        const found = seen.find(pred);
        if (found) return resolve(found);
        const waiter = { pred, resolve };
        waiters.push(waiter);
        setTimeout(() => {
          const i = waiters.indexOf(waiter);
          if (i >= 0) waiters.splice(i, 1);
          reject(new Error(`timeout waiting on ${label}`));
        }, timeoutMs);
      }),
    open: () =>
      new Promise((resolve, reject) => {
        ws.addEventListener('open', resolve, { once: true });
        ws.addEventListener('error', reject, { once: true });
        setTimeout(() => reject(new Error(`${label} open timeout`)), 10000);
      }),
  };
}

const ROOM_RE = /^[A-HJ-NP-Z2-9]{4}$/;

async function main() {
  // 1. Health check
  const health = await fetch(BASE + '/');
  const healthJson = await health.json();
  log('GET / health', health.ok && healthJson.ok === true && healthJson.service === 'quran-duel', JSON.stringify(healthJson));

  // 2. Host creates a room
  const A = makeClient('A', WS_BASE + '/ws');
  await A.open();
  A.send({ type: 'create', name: 'Aisha' });
  const created = await A.waitFor((m) => m.type === 'created');
  const room = created.room;
  log('create room', ROOM_RE.test(room) && created.youAreHost === true, `room=${room} playerId=${created.playerId}`);
  const hostId = created.playerId;

  // 3. B and C join via /ws?room=CODE
  const B = makeClient('B', `${WS_BASE}/ws?room=${room}`);
  await B.open();
  B.send({ type: 'join', room, name: 'Bilal' });
  const joinedB = await B.waitFor((m) => m.type === 'joined');
  log('B joins', joinedB.room === room && joinedB.players.length === 2, `players=${joinedB.players.map((p) => p.name).join(',')}`);

  const C = makeClient('C', `${WS_BASE}/ws?room=${room}`);
  await C.open();
  C.send({ type: 'join', room, name: 'Cem' });
  const joinedC = await C.waitFor((m) => m.type === 'joined');
  log('C joins', joinedC.room === room && joinedC.players.length === 3, `players=${joinedC.players.map((p) => p.name).join(',')}`);

  const roomA = await A.waitFor((m) => m.type === 'room' && m.players.length === 3);
  log('host sees 3 players', roomA.players.length === 3, roomA.players.map((p) => `${p.name}${p.host ? '(host)' : ''}`).join(','));

  // 4. Bad room join is rejected
  const D = makeClient('D', WS_BASE + '/ws');
  await D.open();
  D.send({ type: 'join', room: 'ZZZZ', name: 'Dana' });
  const errD = await D.waitFor((m) => m.type === 'error');
  log('join unknown room rejected', /not found/i.test(errD.message), errD.message);
  D.ws.close();

  // 5. Host sets 2 questions and starts (3s per question to test timer expiry)
  const questions = [
    { text: 'Q1', choices: ['a', 'b', 'c', 'd'], correctIndex: 1, meta: { page: 7 } },
    { text: 'Q2', choices: ['a', 'b', 'c', 'd'], correctIndex: 2, meta: { page: 8 } },
  ];
  A.send({ type: 'questions', questions });
  await sleep(300);
  A.send({ type: 'start', settings: { rounds: 2, secondsPerQuestion: 3 } });
  const q1 = await A.waitFor((m) => m.type === 'question' && m.index === 0);
  log('Q1 broadcast', q1.total === 2 && q1.q.text === 'Q1' && typeof q1.deadline === 'number', `deadline in ${q1.deadline - Date.now()}ms`);
  await B.waitFor((m) => m.type === 'question' && m.index === 0);
  await C.waitFor((m) => m.type === 'question' && m.index === 0);

  // 6. A answers correctly first -> 2 pts (3 players). C answers correctly second -> 1 pt.
  //    B answers wrong -> error + locked out; B answers again -> rejected.
  A.send({ type: 'answer', choice: 1 });
  await sleep(200);
  C.send({ type: 'answer', choice: 1 });
  await sleep(200);
  B.send({ type: 'answer', choice: 0 });
  const errB = await B.waitFor((m) => m.type === 'error' && /wrong/i.test(m.message));
  log('B wrong answer -> error', !!errB, errB.message);
  B.send({ type: 'answer', choice: 1 });
  const errB2 = await B.waitFor((m) => m.type === 'error' && /already answered/i.test(m.message));
  log('B second answer rejected', !!errB2, errB2.message);

  const reveal1 = await A.waitFor((m) => m.type === 'reveal');
  const scoreA = reveal1.scores.find((s) => s.id === hostId);
  const scoreC = reveal1.scores.find((s) => s.name === 'Cem');
  const scoreB = reveal1.scores.find((s) => s.name === 'Bilal');
  log(
    'reveal Q1 scores',
    reveal1.correctChoice === 1 &&
      scoreA?.score === 2 &&
      scoreC?.score === 1 &&
      scoreB?.score === 0 &&
      reveal1.scorers.length === 2 &&
      reveal1.scorers[0] === hostId &&
      reveal1.scorers[1] === scoreC?.id &&
      reveal1.points?.[hostId] === 2 &&
      reveal1.points?.[scoreC?.id] === 1,
    JSON.stringify(reveal1.scores),
  );

  // 7. Q2: nobody answers -> timer expiry (3s) -> reveal with no scorers -> gameOver
  const q2 = await A.waitFor((m) => m.type === 'question' && m.index === 1);
  log('Q2 auto-advanced', !!q2, `index=${q2.index}`);
  const reveal2 = await A.waitFor((m) => m.type === 'reveal' && m.correctChoice === 2, 20000);
  log('reveal Q2 by timer expiry', reveal2.correctChoice === 2 && reveal2.scorers.length === 0, JSON.stringify(reveal2.scores));
  const over = await A.waitFor((m) => m.type === 'gameOver', 20000);
  const finalA = over.scores.find((s) => s.id === hostId);
  const finalC = over.scores.find((s) => s.name === 'Cem');
  log('gameOver final scores', over.scores.length === 3 && finalA?.score === 2 && finalC?.score === 1, JSON.stringify(over.scores));

  for (const cl of [A, B, C]) {
    try {
      cl.ws.close();
    } catch {
      // ignore
    }
  }
  const passed = LOG.filter((l) => l.includes('FAIL')).length === 0;
  console.log(passed ? '\nALL CHECKS PASSED' : '\nSOME CHECKS FAILED');
  const dir = dirname(fileURLToPath(import.meta.url));
  writeFileSync(join(dir, 'test-transcript.txt'), LOG.join('\n') + `\n${passed ? 'ALL CHECKS PASSED' : 'SOME CHECKS FAILED'}\n`);
  if (!passed) process.exit(1);
}

main().catch((e) => {
  log('test run', false, e.message);
  console.error(e);
  const dir = dirname(fileURLToPath(import.meta.url));
  writeFileSync(join(dir, 'test-transcript.txt'), LOG.join('\n') + '\nTEST RUN ERROR: ' + e.message + '\n');
  process.exit(1);
});
