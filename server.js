// 戰棋對決 線上伺服器：不需要安裝任何套件，只用 Node.js 內建功能（HTTP + WebSocket）。
// 負責：在線人數、配對大廳（滿 8 人或超過時間就開局，缺的位置由各玩家自己的電腦用人機補上）、
// 每回合的同步（準備好 → 一起開戰 → 戰完 → 一起進下一回合）、轉送各玩家的陣容。
// 每位玩家的戰鬥結果由自己的電腦計算，伺服器不模擬戰鬥。
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const ROOM_SIZE = 8;                                              // 一場最多幾位真人
const FILL_MS = Number(process.env.FILL_MS) || 60000;             // 配對滿這麼久還沒湊滿就直接開局
const READY_GRACE = Number(process.env.READY_GRACE) || 4000;      // 第一位準備好後，最多再等其他人這麼久就開戰
const DONE_GRACE = Number(process.env.DONE_GRACE) || 40000;       // 第一位打完後，最多再等其他人這麼久就進下一回合
const MAX_PAYLOAD = 512 * 1024;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const clients = new Map();       // 連線編號 → client
const lobbies = new Map();       // 賽季 → { season, members: Set, created }
let nextId = 1;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end(`戰棋對決伺服器運作中，目前在線 ${clients.size} 人\n`);
});

/* ---------- WebSocket（RFC 6455 的文字訊息部分） ---------- */
server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || req.headers.upgrade?.toLowerCase() !== 'websocket') return socket.destroy();
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
  socket.setNoDelay(true);
  const client = { id: String(nextId++), name: '', socket, buf: Buffer.alloc(0), frag: [], alive: true, lobby: null, room: null, open: true };
  clients.set(client.id, client);
  socket.on('data', chunk => onData(client, chunk));
  socket.on('close', () => onClose(client));
  socket.on('error', () => socket.destroy());
  send(client, { t: 'welcome', id: client.id });
  broadcastOnline();
});

function frame(op, payload) {
  const len = payload.length;
  const head = len < 126 ? Buffer.from([0x80 | op, len])
    : len < 65536 ? Buffer.from([0x80 | op, 126, len >> 8, len & 255])
    : Buffer.concat([Buffer.from([0x80 | op, 127]), (() => { const b = Buffer.alloc(8); b.writeBigUInt64BE(BigInt(len)); return b; })()]);
  return Buffer.concat([head, payload]);
}
function send(client, obj) {
  if (!client.open) return;
  try { client.socket.write(frame(0x1, Buffer.from(JSON.stringify(obj)))); } catch { /* 對方已斷線 */ }
}
function onData(client, chunk) {
  client.buf = Buffer.concat([client.buf, chunk]);
  for (;;) {
    const buf = client.buf;
    if (buf.length < 2) return;
    const fin = buf[0] & 0x80, op = buf[0] & 0x0f, masked = buf[1] & 0x80;
    let len = buf[1] & 0x7f, off = 2;
    if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (buf.length < 10) return; len = Number(buf.readBigUInt64BE(2)); off = 10; }
    if (len > MAX_PAYLOAD) return client.socket.destroy();
    const need = off + (masked ? 4 : 0) + len;
    if (buf.length < need) return;
    let payload = buf.subarray(off + (masked ? 4 : 0), need);
    if (masked) { const mask = buf.subarray(off, off + 4); payload = Buffer.from(payload.map((b, i) => b ^ mask[i % 4])); }
    client.buf = buf.subarray(need);
    if (op === 0x8) return client.socket.end(frame(0x8, Buffer.alloc(0)));
    if (op === 0x9) { client.socket.write(frame(0xA, payload)); continue; }
    if (op === 0xA) { client.alive = true; continue; }
    client.frag.push(payload);
    if (!fin) continue;
    const text = Buffer.concat(client.frag).toString('utf8');
    client.frag = [];
    let msg;
    try { msg = JSON.parse(text); } catch { continue; }
    try { onMessage(client, msg); } catch (e) { console.error('處理訊息失敗', e); }
  }
}
function onClose(client) {
  if (!client.open) return;
  client.open = false;
  clients.delete(client.id);
  leaveLobby(client);
  leaveRoom(client);
  broadcastOnline();
}
const broadcastOnline = () => clients.forEach(c => send(c, { t: 'online', n: clients.size }));
setInterval(() => {                                    // 定時檢查連線、更新在線人數（也讓免費主機不被當成閒置）
  clients.forEach(c => { if (!c.alive) return c.socket.destroy(); c.alive = false; try { c.socket.write(frame(0x9, Buffer.alloc(0))); } catch { /* 已斷線 */ } });
  broadcastOnline();
}, 25000);

/* ---------- 配對大廳 ---------- */
function joinLobby(client, season) {
  leaveLobby(client);
  let lobby = lobbies.get(season);
  if (!lobby) lobbies.set(season, lobby = { season, members: new Set(), created: Date.now() });
  if (!lobby.members.size) lobby.created = Date.now();
  lobby.members.add(client);
  client.lobby = lobby;
  tellLobby(lobby);
}
function leaveLobby(client) {
  const lobby = client.lobby;
  if (!lobby) return;
  lobby.members.delete(client);
  client.lobby = null;
  if (lobby.members.size) tellLobby(lobby); else lobbies.delete(lobby.season);
}
const tellLobby = lobby => lobby.members.forEach(c => send(c, { t: 'lobby', count: lobby.members.size, elapsed: (Date.now() - lobby.created) / 1000 }));
setInterval(() => {
  for (const lobby of lobbies.values()) {
    if (lobby.members.size >= ROOM_SIZE || Date.now() - lobby.created >= FILL_MS) startRoom(lobby);
    else tellLobby(lobby);
  }
}, 1000);

/* ---------- 一場遊戲 ---------- */
// room: { players: Map(編號 → { client, name, alive, ready, done, snap }), n（第幾個回合）, phase, go, met }
function startRoom(lobby) {
  lobbies.delete(lobby.season);
  const members = [...lobby.members].slice(0, ROOM_SIZE);
  members.forEach(c => { c.lobby = null; });
  const room = { players: new Map(), n: 1, phase: 'prep', go: null, met: new Map(), stage: 0, readyTimer: null, doneTimer: null };
  members.forEach(c => { c.room = room; room.players.set(c.id, { client: c, name: c.name, alive: true, ready: false, done: false, snap: null }); });
  const humans = members.map(c => ({ id: c.id, name: c.name }));
  members.forEach(c => send(c, { t: 'start', season: lobby.season, you: c.id, humans }));
}
const alivePlayers = room => [...room.players.values()].filter(p => p.alive && p.client.open);
const snaps = room => Object.fromEntries([...room.players].filter(([, p]) => p.snap && p.alive).map(([id, p]) => [id, p.snap]));      // 已離開或淘汰的人不再傳陣容（免得把他的生命蓋回去）
const toRoom = (room, msg, except = null) => room.players.forEach(p => { if (p.client !== except) send(p.client, msg); });

function leaveRoom(client) {
  const room = client.room;
  if (!room) return;
  client.room = null;
  const player = room.players.get(client.id);
  if (player?.alive) {
    player.alive = false;
    toRoom(room, { t: 'left', id: client.id }, client);
  }
  if (!alivePlayers(room).length) { clearTimeout(room.readyTimer); clearTimeout(room.doneTimer); return; }
  checkReady(room);
  checkDone(room);
}

function onReady(room, player, msg) {
  if (msg.n !== room.n) return;
  if (msg.snap) player.snap = msg.snap;
  if (room.phase === 'battle') return send(player.client, room.go);          // 來晚了：直接給這回合已經配好的結果
  player.ready = true;
  room.kind = msg.kind;
  room.stage = msg.stage;
  if (!room.readyTimer) room.readyTimer = setTimeout(() => resolveReady(room), READY_GRACE);
  checkReady(room);
}
function checkReady(room) {
  if (room.phase === 'prep' && alivePlayers(room).length && alivePlayers(room).every(p => p.ready)) resolveReady(room);
}
// 全部準備好（或等太久）：配好這回合的對手（真人之間盡量不重複），一起開戰
function resolveReady(room) {
  if (room.phase !== 'prep') return;
  clearTimeout(room.readyTimer);
  room.readyTimer = null;
  room.phase = 'battle';
  const alive = alivePlayers(room).map(p => p.client.id);
  const pairs = [];
  if (room.kind === 'pvp' && alive.length > 1) {
    if (room.metStage !== room.stage) { room.met.clear(); room.metStage = room.stage; }
    const seen = (a, b) => room.met.get(a)?.has(b) ? 1 : 0;
    let best = null;
    for (let tries = 0; tries < 60 && best?.cost !== 0; tries++) {
      const order = alive.slice().sort(() => Math.random() - 0.5);
      const list = [];
      let cost = 0;
      for (let i = 0; i + 1 < order.length; i += 2) { list.push([order[i], order[i + 1]]); cost += seen(order[i], order[i + 1]); }
      if (!best || cost < best.cost) best = { list, cost };
    }
    pairs.push(...best.list);
    for (const [a, b] of pairs) {
      if (!room.met.has(a)) room.met.set(a, new Set());
      if (!room.met.has(b)) room.met.set(b, new Set());
      room.met.get(a).add(b);
      room.met.get(b).add(a);
    }
  }
  room.go = { t: 'go', n: room.n, pairs, snaps: snaps(room) };
  toRoom(room, room.go);
}

function onDone(room, player, msg) {
  if (msg.n < room.n) return send(player.client, { t: 'round', n: room.n, snaps: snaps(room) });      // 來晚了：這回合已經往下走了
  if (msg.n > room.n) return;
  if (msg.snap) player.snap = msg.snap;
  player.done = true;
  toRoom(room, { t: 'snap', id: player.client.id, snap: player.snap }, player.client);
  if (!room.doneTimer) room.doneTimer = setTimeout(() => nextRound(room), DONE_GRACE);
  checkDone(room);
}
function checkDone(room) {
  if (room.phase === 'battle' && alivePlayers(room).length && alivePlayers(room).every(p => p.done)) nextRound(room);
}
function nextRound(room) {
  if (room.phase !== 'battle') return;
  clearTimeout(room.doneTimer);
  room.doneTimer = null;
  room.n++;
  room.phase = 'prep';
  room.go = null;
  room.players.forEach(p => { p.ready = false; p.done = false; });
  toRoom(room, { t: 'round', n: room.n, snaps: snaps(room) });
}

function onMessage(client, msg) {
  switch (msg.t) {
    case 'hello': client.name = String(msg.name ?? '').slice(0, 12) || `玩家${client.id}`; break;
    case 'queue': client.name ||= `玩家${client.id}`; if (!client.room) joinLobby(client, Number(msg.season) || 1); break;
    case 'cancel': leaveLobby(client); break;
    case 'snap': {
      const room = client.room;
      if (!room || typeof msg.snap !== 'object') break;
      room.players.get(client.id).snap = msg.snap;
      toRoom(room, { t: 'snap', id: client.id, snap: msg.snap }, client);
      break;
    }
    case 'ready': case 'done': {
      const room = client.room;
      const player = room?.players.get(client.id);
      if (!player?.alive) break;
      (msg.t === 'ready' ? onReady : onDone)(room, player, msg);
      break;
    }
    case 'leave': case 'dead': leaveRoom(client); break;
    default: break;
  }
}

server.listen(PORT, () => console.log(`戰棋對決伺服器已啟動，連接埠 ${PORT}`));
