// Quran Duel — live multiplayer room server
// Cloudflare Worker + one Durable Object (QuranDuelRoom) per room.
// Protocol: JSON over WebSocket at /ws. Health: GET / -> {ok:true, service:'quran-duel'}.
// The DO is the authority on scoring and timing. Question objects are opaque
// ({text, choices, correctIndex, meta}) and are broadcast as-is; the DO never
// inspects Quran content.

const ROOM_CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // no 0/O/1/I
const ROOM_CODE_RE = /^[A-HJ-NP-Z2-9]{4}$/;
const ROOM_TTL_MS = 2 * 60 * 60 * 1000; // rooms expire after 2h idle
const REVEAL_MS = 4000; // pause on the reveal before the next question
const MAX_PLAYERS = 4;
const MIN_PLAYERS = 2;

function makeRoomCode() {
  const buf = new Uint8Array(4);
  crypto.getRandomValues(buf);
  return [...buf].map((b) => ROOM_CODE_CHARS[b % ROOM_CODE_CHARS.length]).join('');
}

function cleanName(n) {
  if (typeof n !== 'string') return '';
  return n.trim().slice(0, 20);
}

// Points per question, by player count and rank among correct answers:
// 4 players: 1st=3, 2nd=2, 3rd/4th=1; 3 players: 1st=2, rest=1;
// 2 players: 1st=1, 2nd=0. Only correct answers score.
function pointsFor(playerCount, order) {
  if (playerCount <= 2) return order === 0 ? 1 : 0;
  return Math.max(1, playerCount - 1 - order);
}

function json(data, headers = {}, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { 'Content-Type': 'application/json', ...headers },
  });
}

function freshState(room) {
  const now = Date.now();
  return {
    room,
    status: 'lobby', // lobby | playing | over
    players: [], // {id, name, score, host, connected, joinedAt}
    hostId: null,
    juz: null, // 0 = whole Quran, 1-30 = Juz number; chosen by host in lobby
    questions: [],
    settings: { rounds: 0, secondsPerQuestion: 20 },
    currentIndex: -1,
    total: 0,
    deadline: 0,
    scorers: [], // playerIds that scored on the current question, in correct-answer order
    points: {}, // playerId -> points earned on the current question
    answers: {}, // playerId -> choice, current question
    lockedOut: {}, // playerId -> true, current question
    pendingAlarm: null, // 'question' | 'reveal' | 'expire'
    createdAt: now,
    lastActiveAt: now,
  };
}

export class QuranDuelRoom {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    // Live sockets, restored across hibernation via attachments.
    this.sockets = new Map(); // WebSocket -> {playerId, name, connectedAt, pendingCode}
    for (const ws of ctx.getWebSockets()) {
      try {
        const att = ws.deserializeAttachment();
        if (att) this.sockets.set(ws, att);
      } catch {
        // ignore sockets without an attachment
      }
    }
    this.state = null;
    this.ready = ctx.blockConcurrencyWhile(async () => {
      this.state = (await ctx.storage.get('state')) || null;
    });
  }

  // ---------- helpers ----------

  async save() {
    if (!this.state) return;
    this.state.lastActiveAt = Date.now();
    await this.ctx.storage.put('state', this.state);
  }

  async maybeExpire() {
    if (this.state && Date.now() - this.state.lastActiveAt > ROOM_TTL_MS) {
      await this.ctx.storage.deleteAll();
      this.state = null;
      return true;
    }
    return false;
  }

  async scheduleExpiry() {
    const st = this.state;
    if (!st) return;
    st.pendingAlarm = 'expire';
    await this.ctx.storage.setAlarm(Date.now() + ROOM_TTL_MS);
    await this.save();
  }

  send(ws, obj) {
    try {
      ws.send(JSON.stringify(obj));
    } catch {
      this.sockets.delete(ws);
    }
  }

  broadcast(obj) {
    const data = JSON.stringify(obj);
    for (const ws of [...this.sockets.keys()]) {
      try {
        ws.send(data);
      } catch {
        this.sockets.delete(ws);
      }
    }
  }

  publicPlayers() {
    if (!this.state) return [];
    return this.state.players.map((p) => ({
      id: p.id,
      name: p.name,
      score: p.score,
      host: p.id === this.state.hostId,
      connected: p.connected,
    }));
  }

  publicScores() {
    if (!this.state) return [];
    return [...this.state.players]
      .sort((a, b) => b.score - a.score)
      .map((p) => ({ id: p.id, name: p.name, score: p.score }));
  }

  broadcastRoom() {
    if (!this.state) return;
    this.broadcast({
      type: 'room',
      room: this.state.room,
      players: this.publicPlayers(),
      status: this.state.status,
    });
  }

  // ---------- HTTP (upgrade + debug) ----------

  async fetch(request) {
    await this.ready;
    const url = new URL(request.url);
    if (request.headers.get('Upgrade') === 'websocket') {
      const pair = new WebSocketPair();
      const [client, server] = Object.values(pair);
      this.ctx.acceptWebSocket(server);
      const code =
        request.headers.get('X-Room-Code') || url.searchParams.get('room') || null;
      const att = {
        playerId: null,
        name: null,
        connectedAt: Date.now(),
        pendingCode: code,
      };
      this.sockets.set(server, att);
      try {
        server.serializeAttachment(att);
      } catch {
        // attachment is best-effort; create/join re-attaches
      }
      return new Response(null, { status: 101, webSocket: client });
    }
    if (url.pathname === '/exists') {
      return json({ exists: !!this.state, room: this.state?.room || null });
    }
    return json({
      room: this.state?.room || null,
      status: this.state?.status || null,
      players: this.state ? this.state.players.length : 0,
    });
  }

  // ---------- alarms ----------

  async alarm() {
    await this.ready;
    if (await this.maybeExpire()) return;
    const st = this.state;
    if (!st) return;
    const kind = st.pendingAlarm;
    st.pendingAlarm = null;
    if (kind === 'question') {
      await this.endQuestion();
    } else if (kind === 'reveal') {
      if (st.currentIndex + 1 >= st.total) {
        st.status = 'over';
        await this.save();
        this.broadcast({ type: 'gameOver', scores: this.publicScores() });
        await this.scheduleExpiry();
      } else {
        st.currentIndex += 1;
        await this.startQuestion();
      }
    } else if (kind === 'expire') {
      if (Date.now() - st.lastActiveAt > ROOM_TTL_MS) {
        await this.ctx.storage.deleteAll();
        this.state = null;
      } else {
        await this.scheduleExpiry();
      }
    }
    // unknown/null alarm kind: ignore
  }

  // ---------- game flow ----------

  async startQuestion() {
    const st = this.state;
    st.answers = {};
    st.lockedOut = {};
    st.scorers = [];
    st.points = {};
    st.deadline = Date.now() + st.settings.secondsPerQuestion * 1000;
    st.pendingAlarm = 'question';
    await this.save();
    await this.ctx.storage.setAlarm(st.deadline);
    this.broadcast({
      type: 'question',
      index: st.currentIndex,
      total: st.total,
      q: st.questions[st.currentIndex],
      deadline: st.deadline,
    });
  }

  async endQuestion() {
    const st = this.state;
    if (!st || st.status !== 'playing') return;
    const q = st.questions[st.currentIndex];
    st.pendingAlarm = 'reveal';
    await this.save();
    await this.ctx.storage.setAlarm(Date.now() + REVEAL_MS);
    this.broadcast({
      type: 'reveal',
      correctChoice: q ? q.correctIndex : null,
      scores: this.publicScores(),
      scorers: [...st.scorers],
      points: { ...st.points },
    });
  }

  async checkQuestionEnd() {
    const st = this.state;
    if (!st || st.status !== 'playing') return;
    const active = st.players.filter((p) => p.connected);
    if (active.length === 0) {
      await this.endQuestion();
      return;
    }
    const done = active.every(
      (p) => st.answers[p.id] !== undefined || st.lockedOut[p.id],
    );
    if (done) await this.endQuestion();
  }

  // ---------- WebSocket events ----------

  async webSocketMessage(ws, message) {
    await this.ready;
    let msg;
    try {
      msg = JSON.parse(message);
    } catch {
      return this.send(ws, { type: 'error', message: 'invalid JSON' });
    }
    await this.maybeExpire();
    switch (msg.type) {
      case 'create':
        return this.onCreate(ws, msg);
      case 'join':
        return this.onJoin(ws, msg);
      case 'juz':
        return this.onJuz(ws, msg);
      case 'questions':
        return this.onQuestions(ws, msg);
      case 'start':
        return this.onStart(ws, msg);
      case 'answer':
        return this.onAnswer(ws, msg);
      case 'leave':
        return this.onLeave(ws, msg);
      default:
        return this.send(ws, { type: 'error', message: 'unknown message type' });
    }
  }

  async webSocketClose(ws, code, reason, wasClean) {
    await this.ready;
    const att = this.sockets.get(ws);
    this.sockets.delete(ws);
    if (!att || !att.playerId || !this.state) return;
    const st = this.state;
    const player = st.players.find((p) => p.id === att.playerId);
    if (!player) return;
    player.connected = false;
    if (player.id === st.hostId) {
      const remaining = st.players.filter((p) => p.connected);
      if (remaining.length) {
        remaining.sort((a, b) => a.joinedAt - b.joinedAt);
        st.hostId = remaining[0].id;
      }
    }
    await this.save();
    this.broadcastRoom();
    await this.checkQuestionEnd();
  }

  async webSocketError(ws, error) {
    // The close handler follows; nothing to do here.
    this.sockets.delete(ws);
  }

  // ---------- message handlers ----------

  async onCreate(ws, msg) {
    const att = this.sockets.get(ws) || {};
    if (att.playerId) {
      return this.send(ws, { type: 'error', message: 'already in a room' });
    }
    const name = cleanName(msg.name);
    if (!name) return this.send(ws, { type: 'error', message: 'name is required' });
    if (this.state) {
      return this.send(ws, { type: 'error', message: 'room already exists' });
    }
    const code = att.pendingCode || null;
    if (!code || !ROOM_CODE_RE.test(code)) {
      return this.send(ws, {
        type: 'error',
        message: 'no room code assigned; reconnect to /ws',
      });
    }
    const playerId = crypto.randomUUID();
    const now = Date.now();
    this.state = freshState(code);
    this.state.players.push({
      id: playerId,
      name,
      score: 0,
      host: true,
      connected: true,
      joinedAt: now,
    });
    this.state.hostId = playerId;
    await this.save();
    await this.scheduleExpiry();
    const newAtt = { playerId, name, connectedAt: now, pendingCode: null };
    this.sockets.set(ws, newAtt);
    try {
      ws.serializeAttachment(newAtt);
    } catch {
      // ignore
    }
    this.send(ws, { type: 'created', room: code, playerId, youAreHost: true });
    this.broadcastRoom();
  }

  async onJoin(ws, msg) {
    const att = this.sockets.get(ws) || {};
    if (att.playerId) {
      return this.send(ws, { type: 'error', message: 'already in a room' });
    }
    const name = cleanName(msg.name);
    if (!name) return this.send(ws, { type: 'error', message: 'name is required' });
    const room = typeof msg.room === 'string' ? msg.room.toUpperCase() : '';
    if (!room) return this.send(ws, { type: 'error', message: 'room is required' });
    if (!this.state) {
      return this.send(ws, {
        type: 'error',
        message: `room not found; connect to /ws?room=${room}`,
      });
    }
    if (this.state.room !== room) {
      return this.send(ws, {
        type: 'error',
        message: `wrong room; connect to /ws?room=${room}`,
      });
    }
    const st = this.state;
    // Reconnect: a disconnected player with the same name takes their seat back.
    const returning = st.players.find((p) => p.name === name && !p.connected);
    if (returning) {
      returning.connected = true;
      await this.save();
      const newAtt = {
        playerId: returning.id,
        name,
        connectedAt: Date.now(),
        pendingCode: null,
      };
      this.sockets.set(ws, newAtt);
      try {
        ws.serializeAttachment(newAtt);
      } catch {
        // ignore
      }
      this.send(ws, {
        type: 'joined',
        room: st.room,
        players: this.publicPlayers(),
        youAreHost: returning.id === st.hostId,
      });
      if (st.juz != null) this.send(ws, { type: 'juz', juz: st.juz });
      this.broadcastRoom();
      return;
    }
    if (st.status !== 'lobby') {
      return this.send(ws, { type: 'error', message: 'game already started' });
    }
    if (st.players.length >= MAX_PLAYERS) {
      return this.send(ws, { type: 'error', message: 'room is full' });
    }
    const playerId = crypto.randomUUID();
    const now = Date.now();
    st.players.push({
      id: playerId,
      name,
      score: 0,
      host: false,
      connected: true,
      joinedAt: now,
    });
    await this.save();
    const newAtt = { playerId, name, connectedAt: now, pendingCode: null };
    this.sockets.set(ws, newAtt);
    try {
      ws.serializeAttachment(newAtt);
    } catch {
      // ignore
    }
    this.send(ws, {
      type: 'joined',
      room: st.room,
      players: this.publicPlayers(),
      youAreHost: false,
    });
    if (st.juz != null) this.send(ws, { type: 'juz', juz: st.juz });
    this.broadcastRoom();
  }

  async onJuz(ws, msg) {
    const att = this.sockets.get(ws) || {};
    if (!att.playerId || !this.state) {
      return this.send(ws, { type: 'error', message: 'not in a room' });
    }
    if (att.playerId !== this.state.hostId) {
      return this.send(ws, { type: 'error', message: 'only the host can choose the juz' });
    }
    if (this.state.status !== 'lobby') {
      return this.send(ws, { type: 'error', message: 'game already started' });
    }
    const juz = Number(msg.juz);
    if (!Number.isInteger(juz) || juz < 0 || juz > 30) {
      return this.send(ws, { type: 'error', message: 'invalid juz' });
    }
    this.state.juz = juz;
    await this.save();
    this.broadcast({ type: 'juz', juz });
  }

  async onQuestions(ws, msg) {
    const att = this.sockets.get(ws) || {};
    if (!att.playerId || !this.state) {
      return this.send(ws, { type: 'error', message: 'not in a room' });
    }
    if (att.playerId !== this.state.hostId) {
      return this.send(ws, { type: 'error', message: 'only the host can set questions' });
    }
    if (this.state.status !== 'lobby') {
      return this.send(ws, { type: 'error', message: 'game already started' });
    }
    if (!Array.isArray(msg.questions) || msg.questions.length === 0) {
      return this.send(ws, {
        type: 'error',
        message: 'questions must be a non-empty array',
      });
    }
    this.state.questions = msg.questions;
    await this.save();
    this.broadcastRoom();
  }

  async onStart(ws, msg) {
    const att = this.sockets.get(ws) || {};
    if (!att.playerId || !this.state) {
      return this.send(ws, { type: 'error', message: 'not in a room' });
    }
    const st = this.state;
    if (att.playerId !== st.hostId) {
      return this.send(ws, { type: 'error', message: 'only the host can start' });
    }
    if (st.status !== 'lobby') {
      return this.send(ws, { type: 'error', message: 'game already started' });
    }
    if (st.players.filter((p) => p.connected).length < MIN_PLAYERS) {
      return this.send(ws, {
        type: 'error',
        message: 'need at least 2 players to start',
      });
    }
    if (!st.questions.length) {
      return this.send(ws, { type: 'error', message: 'no questions set' });
    }
    const s = msg.settings || {};
    const rounds = Math.max(1, Math.min(s.rounds || st.questions.length, st.questions.length));
    const seconds = Math.max(5, Math.min(s.secondsPerQuestion || 20, 120));
    st.settings = { rounds, secondsPerQuestion: seconds };
    st.status = 'playing';
    st.total = rounds;
    st.currentIndex = 0;
    await this.startQuestion();
  }

  async onAnswer(ws, msg) {
    const att = this.sockets.get(ws) || {};
    if (!att.playerId || !this.state) {
      return this.send(ws, { type: 'error', message: 'not in a room' });
    }
    const st = this.state;
    if (st.status !== 'playing') {
      return this.send(ws, { type: 'error', message: 'game is not in progress' });
    }
    const player = st.players.find((p) => p.id === att.playerId);
    if (!player) {
      return this.send(ws, { type: 'error', message: 'you are not in this room' });
    }
    if (Date.now() > st.deadline) {
      return this.send(ws, { type: 'error', message: 'too late' });
    }
    if (st.answers[player.id] !== undefined || st.lockedOut[player.id]) {
      return this.send(ws, { type: 'error', message: 'already answered' });
    }
    const q = st.questions[st.currentIndex];
    const choice = msg.choice;
    st.answers[player.id] = choice;
    if (choice === q.correctIndex) {
      // Points by speed rank among correct answers (see pointsFor):
      // 4 players 3/2/1/1, 3 players 2/1/1, 2 players 1/0.
      const pts = pointsFor(st.players.length, st.scorers.length);
      if (pts > 0) {
        player.score += pts;
        st.scorers.push(player.id);
        st.points[player.id] = pts;
      }
      await this.save();
      await this.checkQuestionEnd();
    } else {
      st.lockedOut[player.id] = true;
      await this.save();
      this.send(ws, { type: 'error', message: 'wrong answer' });
      await this.checkQuestionEnd();
    }
  }

  async onLeave(ws, msg) {
    const att = this.sockets.get(ws) || {};
    this.sockets.delete(ws);
    if (!att.playerId || !this.state) {
      try {
        ws.close(1000, 'bye');
      } catch {
        // ignore
      }
      return;
    }
    const st = this.state;
    const idx = st.players.findIndex((p) => p.id === att.playerId);
    if (idx >= 0) {
      const wasHost = st.players[idx].id === st.hostId;
      st.players.splice(idx, 1);
      if (st.players.length === 0) {
        await this.ctx.storage.deleteAll();
        this.state = null;
      } else {
        if (wasHost) {
          const remaining = [...st.players].sort((a, b) => a.joinedAt - b.joinedAt);
          st.hostId = remaining[0].id;
        }
        await this.save();
        this.broadcastRoom();
        await this.checkQuestionEnd();
      }
    }
    try {
      ws.close(1000, 'bye');
    } catch {
      // ignore
    }
  }
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const cors = {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type, Upgrade',
    };
    if (request.method === 'OPTIONS') {
      return new Response(null, { headers: cors });
    }
    if (url.pathname === '/' && request.method === 'GET') {
      return json({ ok: true, service: 'quran-duel' }, cors);
    }
    if (url.pathname === '/ws') {
      if (request.headers.get('Upgrade') !== 'websocket') {
        return json({ error: 'expected WebSocket upgrade' }, cors, 400);
      }
      let room = url.searchParams.get('room');
      const headers = new Headers(request.headers);
      if (!room) {
        // Fresh connection: allocate an unused 4-character room code.
        for (let i = 0; i < 5; i++) {
          const code = makeRoomCode();
          const stub = env.QURAN_DUEL_ROOM.get(env.QURAN_DUEL_ROOM.idFromName(code));
          try {
            const res = await stub.fetch('https://room/exists');
            const data = await res.json();
            if (!data.exists) {
              room = code;
              break;
            }
          } catch {
            room = code;
            break;
          }
        }
        if (!room) {
          return json({ error: 'could not allocate a room code' }, cors, 503);
        }
        headers.set('X-Room-Code', room);
      } else {
        room = room.toUpperCase();
        if (!ROOM_CODE_RE.test(room)) {
          return json({ error: 'invalid room code' }, cors, 400);
        }
      }
      const stub = env.QURAN_DUEL_ROOM.get(env.QURAN_DUEL_ROOM.idFromName(room));
      return stub.fetch(new Request(request.url, { headers, method: 'GET' }));
    }
    return json({ error: 'not found' }, cors, 404);
  },
};
