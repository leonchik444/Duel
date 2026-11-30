'use strict';
/**
 * DUEL 3D — Day 1: сервер онлайн-прототипа.
 * Один файл, одна зависимость (ws). Отдаёт index.html и принимает WebSocket на том же порту.
 *
 * Сервер авторитетный: клиент шлёт только НАПРАВЛЕНИЕ джойстика (x, z от -1 до 1),
 * а позиции считает сервер (скорость, границы арены, столкновения игроков).
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;

// ---- параметры игры (сервер — единственный источник правды) ----
const TICK_HZ = 30;        // частота симуляции
const SEND_EVERY = 2;      // состояние уходит каждые 2 тика (~15 раз/сек)
const ARENA_R = 10;        // радиус арены
const PLAYER_R = 0.7;      // радиус игрока
const SPEED = 6;           // макс. скорость, ед/сек
const SPAWNS = [{ x: -5, z: 0 }, { x: 5, z: 0 }];

// ---- ограничения безопасности ----
const MAX_ROOMS = 500;
const MAX_PAYLOAD = 512;       // байт на сообщение
const MAX_MSGS_PER_SEC = 60;   // антиспам на одно соединение
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // без I, O, 0, 1
const CODE_LEN = 4;
const CODE_RE = new RegExp('^[' + CODE_ALPHABET + ']{' + CODE_LEN + '}$');

const rooms = new Map(); // code -> { code, players: [p0|null, p1|null], tick }

// ---------- HTTP: отдаём клиент и /health ----------
const INDEX_PATH = path.join(__dirname, 'index.html');

const httpServer = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (req.method !== 'GET' && req.method !== 'HEAD') {
    res.writeHead(405).end();
    return;
  }
  if (url === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('ok');
    return;
  }
  if (url === '/' || url === '/index.html') {
    fs.readFile(INDEX_PATH, (err, data) => {
      if (err) {
        res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('index.html не найден рядом с server.js');
        return;
      }
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'no-cache',
      });
      res.end(req.method === 'HEAD' ? undefined : data);
    });
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not found');
});

// ---------- WebSocket ----------
const wss = new WebSocketServer({ server: httpServer, maxPayload: MAX_PAYLOAD });

function send(ws, obj) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function sendError(ws, code, msg) {
  send(ws, { t: 'error', code, msg });
}

function makeCode() {
  for (let i = 0; i < 50; i++) {
    let c = '';
    for (let j = 0; j < CODE_LEN; j++) c += CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)];
    if (!rooms.has(c)) return c;
  }
  return null;
}

function countPlayers(room) {
  return room.players.filter(Boolean).length;
}

function broadcastRoom(room) {
  const count = countPlayers(room);
  const names = room.players.map((p) => (p ? p.nick : null));
  for (const p of room.players) if (p) send(p.ws, { t: 'room', code: room.code, count, names });
}

function addPlayer(room, ws, nick) {
  const id = room.players[0] ? 1 : 0; // свободный слот
  const sp = SPAWNS[id];
  const p = { ws, id, nick: cleanNick(nick), x: sp.x, z: sp.z, vx: 0, vz: 0, ix: 0, iz: 0 };
  room.players[id] = p;
  ws.ctx = { room, player: p };
  send(ws, { t: 'joined', code: room.code, you: id, count: countPlayers(room), names: room.players.map((q) => (q ? q.nick : null)) });
  // у уже сидящего игрока сбрасываем ввод и возвращаем на старт — честный старт для обоих
  for (const q of room.players) {
    if (!q) continue;
    q.x = SPAWNS[q.id].x; q.z = SPAWNS[q.id].z;
    q.vx = q.vz = q.ix = q.iz = 0;
  }
  broadcastRoom(room);
}

function removePlayer(ws) {
  const ctx = ws.ctx;
  if (!ctx) return;
  ws.ctx = null;
  const { room, player } = ctx;
  room.players[player.id] = null;
  const left = room.players.find(Boolean);
  if (!left) {
    rooms.delete(room.code);
    return;
  }
  left.ix = left.iz = left.vx = left.vz = 0;
  send(left.ws, { t: 'opp_left' });
  broadcastRoom(room);
}

function cleanNick(v) {
  const n = Array.from(String(v == null ? '' : v).replace(/[\u0000-\u001f\u007f<>]/g, '').replace(/\s+/g, ' ').trim()).slice(0, 12).join('').trim();
  return n || 'Игрок';
}

function clamp(v, lo, hi) { return Math.min(hi, Math.max(lo, v)); }

function handleMessage(ws, raw) {
  let msg;
  try { msg = JSON.parse(raw.toString()); } catch (e) { return; }
  if (!msg || typeof msg.t !== 'string') return;

  switch (msg.t) {
    case 'ping':
      send(ws, { t: 'pong', c: typeof msg.c === 'number' ? msg.c : 0 });
      break;

    case 'create': {
      if (ws.ctx) return sendError(ws, 'already_in_room', 'Вы уже в комнате');
      if (rooms.size >= MAX_ROOMS) return sendError(ws, 'server_busy', 'Сервер перегружен, попробуйте позже');
      const code = makeCode();
      if (!code) return sendError(ws, 'server_busy', 'Не удалось создать код, попробуйте ещё раз');
      const room = { code, players: [null, null] };
      rooms.set(code, room);
      addPlayer(room, ws, msg.nick);
      break;
    }

    case 'join': {
      if (ws.ctx) return sendError(ws, 'already_in_room', 'Вы уже в комнате');
      const code = String(msg.code || '').trim().toUpperCase();
      if (!CODE_RE.test(code)) return sendError(ws, 'bad_code', 'Код — это ' + CODE_LEN + ' символа, например K7M2');
      const room = rooms.get(code);
      if (!room) return sendError(ws, 'no_room', 'Комната ' + code + ' не найдена');
      if (countPlayers(room) >= 2) return sendError(ws, 'room_full', 'Комната ' + code + ' уже заполнена');
      addPlayer(room, ws, msg.nick);
      break;
    }

    case 'input': {
      const ctx = ws.ctx;
      if (!ctx || countPlayers(ctx.room) < 2) return;
      let x = Number(msg.x), z = Number(msg.z);
      if (!Number.isFinite(x) || !Number.isFinite(z)) return;
      const len = Math.hypot(x, z);
      if (len > 1) { x /= len; z /= len; } // клиент не может ехать быстрее скорости 1
      ctx.player.ix = x;
      ctx.player.iz = z;
      break;
    }

    case 'leave':
      removePlayer(ws);
      break;
  }
}

wss.on('connection', (ws) => {
  ws.ctx = null;
  ws.isAlive = true;
  ws.winStart = Date.now();
  ws.winCount = 0;

  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    ws.isAlive = true;
    const now = Date.now();
    if (now - ws.winStart > 1000) { ws.winStart = now; ws.winCount = 0; }
    if (++ws.winCount > MAX_MSGS_PER_SEC) { ws.close(1008, 'rate limit'); return; }
    handleMessage(ws, raw);
  });

  ws.on('close', () => removePlayer(ws));
  ws.on('error', () => { /* close придёт следом */ });
});

// ---------- игровой цикл ----------
let tickNo = 0;
const DT = 1 / TICK_HZ;

setInterval(() => {
  tickNo++;
  for (const room of rooms.values()) {
    if (countPlayers(room) < 2) continue;
    const [a, b] = room.players;

    for (const p of [a, b]) {
      p.vx = p.ix * SPEED;
      p.vz = p.iz * SPEED;
      p.x += p.vx * DT;
      p.z += p.vz * DT;
    }

    // игроки не проходят друг сквозь друга
    let dx = b.x - a.x, dz = b.z - a.z;
    let d = Math.hypot(dx, dz);
    const minD = PLAYER_R * 2;
    if (d < minD) {
      if (d < 1e-4) { dx = 1; dz = 0; d = 1; }
      const push = (minD - d) / 2;
      a.x -= (dx / d) * push; a.z -= (dz / d) * push;
      b.x += (dx / d) * push; b.z += (dz / d) * push;
    }

    // границы арены
    const maxR = ARENA_R - PLAYER_R;
    for (const p of [a, b]) {
      const r = Math.hypot(p.x, p.z);
      if (r > maxR) { p.x = (p.x / r) * maxR; p.z = (p.z / r) * maxR; }
    }

    if (tickNo % SEND_EVERY === 0) {
      const r3 = (v) => Math.round(v * 1000) / 1000;
      const state = {
        t: 'state',
        n: tickNo,
        p: [a, b].map((p) => [p.id, r3(p.x), r3(p.z), r3(p.vx), r3(p.vz)]),
      };
      send(a.ws, state);
      send(b.ws, state);
    }
  }
}, 1000 / TICK_HZ);

// ---------- проверка живости соединений (и чтобы прокси не рвал простаивающие) ----------
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    try { ws.ping(); } catch (e) { /* ignore */ }
  }
}, 15000);

httpServer.listen(PORT, '0.0.0.0', () => {
  console.log('DUEL 3D server listening on port ' + PORT);
});

// корректное завершение (Render шлёт SIGTERM при деплое)
process.on('SIGTERM', () => {
  for (const ws of wss.clients) ws.close(1001, 'server restart');
  httpServer.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
});
