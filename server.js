// RecWar relay server: keeps the room list, lets players into rooms and forwards messages.
// The game does not run here; the PC of one player (the host) runs the match.
// If the host leaves or freezes, the room goes to the player in the match with the best connection.
//
// Text messages (JSON): room requests.
// Binary messages: game data. The first byte is the target player (255 = everyone); it is replaced by the sender's number.
'use strict';
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 8080;
const LIMIT = (Number(process.env.LIMIT_GB) || 4) * 1e9; // monthly outbound limit (Render's free 5 GB is shared with other services)
const MAX_CLIENTS = 60, MAX_ROOMS = 15, MAX_PLAYERS = 4;
const MIGRATE_VER = 6; // first game version that can take over a match
const SILENT = (Number(process.env.SILENT_SEC) || 8) * 1000; // a host that stays silent this long counts as gone
const OVERHEAD = 60; // rough allowance for the network headers of each message

// ---------------------------------------------------------------- quota counter
// A free server loses its memory when it sleeps. So the counter is also kept by the players, as a signed note:
// they bring the note back when they connect and the server continues from the highest value.
const SECRET = process.env.SECRET || process.env.RENDER_SERVICE_ID || crypto.randomBytes(16).toString('hex');
const BOOT = crypto.randomBytes(4).toString('hex');
let month = '', base = 0, own = 0;
const sign = (s) => crypto.createHmac('sha256', SECRET).update(s).digest('hex').slice(0, 32);
function roll() {
  const m = new Date().toISOString().slice(0, 7);
  if (m !== month) { month = m; base = 0; own = 0; }
}
const used = () => { roll(); return base + own; };
function note() {
  const s = `${(used(), month)}|${Math.round(used())}|${BOOT}`;
  return `${s}|${sign(s)}`;
}
function readNote(n) {
  if (typeof n !== 'string' || n.length > 200) return;
  const p = n.split('|');
  if (p.length !== 4) return;
  const good = Buffer.from(sign(p.slice(0, 3).join('|'))), got = Buffer.from(p[3]);
  if (good.length !== got.length || !crypto.timingSafeEqual(good, got)) return;
  roll();
  if (p[0] === month && p[2] !== BOOT) base = Math.max(base, Number(p[1]) || 0);
}

// ---------------------------------------------------------------- rooms
const rooms = new Map(); // code -> {id, name, map, mode, max, chat, ver, host: no, peers: Map(no -> ws)}
const clean = (s, n) => String(s ?? '').replace(/[\u0000-\u001f\u007f\u200b-\u200f\u202a-\u202e\u2066-\u2069]/g, '').trim().slice(0, n);
const int = (v, a, b, d) => (Number.isFinite(+v) ? Math.min(b, Math.max(a, Math.round(+v))) : d);

function raw(ws, data, binary) {
  if (ws.readyState !== WebSocket.OPEN) return;
  if (ws.bufferedAmount > 1e6) return ws.terminate(); // connection that cannot keep up
  roll();
  own += data.length + OVERHEAD;
  ws.send(data, { binary });
}
const tell = (ws, o) => raw(ws, JSON.stringify(o), false);
const fail = (ws, code) => tell(ws, { t: 'error', code });
const info = (r) => ({ id: r.id, name: r.name, map: r.map, mode: r.mode, players: r.peers.size, max: r.max, chat: r.chat, ver: r.ver, lock: r.pass !== '' });

// The player with the best connection: low and steady latency. If the difference is small (20 ms), whoever joined first.
const score = (p) => (p.lag === null ? 5000 : p.lag + 2 * p.wobble);
function best(list) {
  const top = Math.min(...list.map(score));
  return list.find((p) => score(p) <= top + 20);
}
// The game's PING packet: [target, 8, last measured latency (2 bytes), time]. Players send it regularly.
const PING = 8;
function measure(ws, d) {
  if (d[1] !== PING || d.length < 8) return;
  const ms = d.readUInt16LE(2);
  if (ms === 0) return; // not measured yet
  if (ws.lag === null) { ws.lag = ms; return; }
  ws.wobble += (Math.abs(ms - ws.lag) - ws.wobble) / 4;
  ws.lag += (ms - ws.lag) / 4;
}

function leave(ws) {
  const r = ws.room;
  if (!r) return;
  ws.room = null;
  r.peers.delete(ws.no);
  if (ws.no !== r.host) return tell(r.peers.get(r.host), { t: 'left', no: ws.no });
  const next = r.ver >= MIGRATE_VER && best([...r.peers.values()].filter((p) => p.able && p.readyState === WebSocket.OPEN));
  if (next) { // must hear it first, to be able to answer the others
    r.host = next.no;
    next.heard = Date.now();
    tell(next, { t: 'host', no: r.host });
    for (const p of r.peers.values()) if (p !== next) tell(p, { t: 'host', no: r.host });
    return;
  }
  rooms.delete(r.id);
  for (const p of r.peers.values()) { p.room = null; tell(p, { t: 'closed' }); }
}

const act = {
  hello(ws, m) { readNote(m.note); ws.ver = int(m.ver, 0, 1e6, 0); act.list(ws); },
  list(ws) { tell(ws, { t: 'rooms', rooms: [...rooms.values()].map(info), note: note(), full: used() >= LIMIT }); },
  create(ws, m) {
    if (ws.room) leave(ws);
    if (used() >= LIMIT) return fail(ws, 'quota');
    if (rooms.size >= MAX_ROOMS) return fail(ws, 'rooms');
    let id; do id = crypto.randomBytes(4).toString('hex'); while (rooms.has(id));
    const r = { id, name: clean(m.name, 28) || 'RecWar', map: clean(m.map, 40), mode: int(m.mode, 0, 2, 0),
      max: int(m.max, 2, MAX_PLAYERS, 2), chat: m.chat !== false, ver: ws.ver, pass: clean(m.pass, 24), host: 0, peers: new Map([[0, ws]]) };
    rooms.set(id, r);
    ws.room = r; ws.no = 0; ws.able = false; ws.lag = null; ws.wobble = 0;
    tell(ws, { t: 'created', room: info(r) });
  },
  join(ws, m) {
    if (ws.room) leave(ws);
    const r = rooms.get(m.id);
    if (!r) return fail(ws, 'gone');
    if (r.ver !== ws.ver) return fail(ws, 'version');
    if (r.peers.size >= r.max) return fail(ws, 'full');
    if (r.pass !== '' && clean(m.pass, 24) !== r.pass) {
      if (++ws.wrong > 10) return ws.terminate(); // guessing passwords
      return fail(ws, 'password');
    }
    let no = 0; while (r.peers.has(no)) no++;
    r.peers.set(no, ws);
    ws.room = r; ws.no = no; ws.able = false; ws.lag = null; ws.wobble = 0;
    tell(ws, { t: 'joined', no, host: r.host, room: info(r) });
  },
  able(ws) { ws.able = true; }, // sees the match: can take over if needed
  update(ws, m) { if (ws.room && ws.no === ws.room.host) ws.room.map = clean(m.map, 40); },
  leave,
};

function game(ws, d) {
  const r = ws.room;
  if (!r || d.length < 2) return;
  const to = d[0];
  d[0] = ws.no;
  if (ws.no !== r.host) measure(ws, d);
  if (ws.no !== r.host) return raw(r.peers.get(r.host), d, true); // players only talk to the host
  ws.heard = Date.now();
  if (to === 255) { for (const p of r.peers.values()) if (p !== ws) raw(p, d, true); }
  else if (to !== r.host && r.peers.get(to)) raw(r.peers.get(to), d, true);
}

// ---------------------------------------------------------------- connections
const web = http.createServer((q, s) => {
  s.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  s.end(`RecWar relay: ${rooms.size} rooms, about ${(used() / 1e9).toFixed(2)} GB this month\n`);
});
const wss = new WebSocketServer({ server: web, maxPayload: 16384, perMessageDeflate: false });

wss.on('connection', (ws) => {
  if (wss.clients.size > MAX_CLIENTS) return ws.close(1013, 'busy');
  Object.assign(ws, { room: null, no: 0, ver: 0, alive: true, budget: 300, wrong: 0, able: false, heard: 0, lag: null, wobble: 0 });
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('close', () => leave(ws));
  ws.on('message', (d, binary) => {
    ws.alive = true;
    if (--ws.budget < 0) return ws.terminate(); // at most ~200 messages per second
    if (binary) return game(ws, d);
    let m;
    try { m = JSON.parse(d.toString()); } catch { return; }
    if (m && typeof m.t === 'string' && Object.hasOwn(act, m.t)) act[m.t](ws, m);
  });
});

let beat = Date.now();
setInterval(() => {
  const now = Date.now(), late = now - beat > 3000; // blame nobody if the server itself was stuck
  beat = now;
  for (const ws of wss.clients) ws.budget = Math.min(600, ws.budget + 200);
  for (const r of [...rooms.values()]) {
    const h = r.peers.get(r.host);
    if (late || r.ver < MIGRATE_VER || ![...r.peers.values()].some((p) => p !== h && p.able)) { h.heard = now; continue; }
    if (now - h.heard > SILENT) { leave(h); tell(h, { t: 'closed', why: 'silent' }); }
  }
}, 1000);
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 15000);

web.listen(PORT, () => console.log(`RecWar relay on port ${PORT}`));
