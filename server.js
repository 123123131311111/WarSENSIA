// WarSENSIA relay — сервер комнат для мультиплеера.
// Без внешних зависимостей: свой минимальный WebSocket (RFC 6455) поверх http.
// Хост (создатель комнаты) ведёт симуляцию; сервер только пересылает сообщения.
//
//   клиент → сервер: {op:"create", name} | {op:"join", room, name} | {op:"pick", tag}
//                    {op:"start"} (только хост) | {op:"cmd", data} (клиент → хост)
//                    {op:"state", ...} (хост → все) | {op:"to", id, data} (хост → один)
//   сервер → клиент: {op:"created"|"joined", room, id, host} | {op:"lobby", players}
//                    {op:"start", players} | {op:"cmd", from, data} | {op:"msg", data}
//                    {op:"left", id} | {op:"closed", reason} | {op:"error", text}

"use strict";
const http = require("http");
const crypto = require("crypto");

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 6;
const MAX_FRAME = 16 * 1024 * 1024;
const rooms = new Map();   // code -> room
let nextClient = 1;

// ---------- HTTP: проверка живости (Render health check, «разбудить» сервер) ----------
const server = http.createServer((req, res) => {
  const info = { ok: true, game: "WarSENSIA", rooms: rooms.size };
  res.writeHead(200, { "Content-Type": "application/json", "Access-Control-Allow-Origin": "*" });
  res.end(JSON.stringify(info));
});

// ---------- WebSocket ----------
server.on("upgrade", (req, socket) => {
  const key = req.headers["sec-websocket-key"];
  if (!key || (req.headers.upgrade || "").toLowerCase() !== "websocket") {
    socket.destroy();
    return;
  }
  const accept = crypto.createHash("sha1").update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
  socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
    "Sec-WebSocket-Accept: " + accept + "\r\n\r\n");
  socket.setNoDelay(true);
  const client = { id: nextClient++, socket, buf: Buffer.alloc(0), frags: [], room: null, name: "", tag: "", alive: true };
  socket.on("data", (chunk) => onData(client, chunk));
  socket.on("close", () => onClose(client));
  socket.on("error", () => onClose(client));
});

function frame(opcode, payload) {
  const len = payload.length;
  let head;
  if (len < 126) {
    head = Buffer.from([0x80 | opcode, len]);
  } else if (len < 65536) {
    head = Buffer.alloc(4);
    head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(len, 2);
  } else {
    head = Buffer.alloc(10);
    head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([head, payload]);
}

function sendRaw(client, text) {
  if (client.socket.destroyed) return;
  client.socket.write(frame(0x1, Buffer.from(text, "utf8")));
}

function send(client, obj) { sendRaw(client, JSON.stringify(obj)); }

function onData(client, chunk) {
  client.buf = Buffer.concat([client.buf, chunk]);
  while (client.buf.length >= 2) {
    const b0 = client.buf[0], b1 = client.buf[1];
    const fin = (b0 & 0x80) !== 0;
    const opcode = b0 & 0x0f;
    const masked = (b1 & 0x80) !== 0;
    let len = b1 & 0x7f;
    let off = 2;
    if (len === 126) {
      if (client.buf.length < 4) return;
      len = client.buf.readUInt16BE(2); off = 4;
    } else if (len === 127) {
      if (client.buf.length < 10) return;
      len = Number(client.buf.readBigUInt64BE(2)); off = 10;
    }
    if (len > MAX_FRAME) { client.socket.destroy(); return; }
    const maskLen = masked ? 4 : 0;
    if (client.buf.length < off + maskLen + len) return;
    let payload = client.buf.subarray(off + maskLen, off + maskLen + len);
    if (masked) {
      const mask = client.buf.subarray(off, off + 4);
      payload = Buffer.from(payload);
      for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
    }
    client.buf = client.buf.subarray(off + maskLen + len);
    if (opcode === 0x8) { client.socket.end(frame(0x8, Buffer.alloc(0))); return; }
    if (opcode === 0x9) { client.socket.write(frame(0xA, payload)); continue; }
    if (opcode === 0xA) { client.alive = true; continue; }
    if (opcode === 0x0 || opcode === 0x1 || opcode === 0x2) {
      client.frags.push(payload);
      if (!fin) continue;
      const text = Buffer.concat(client.frags).toString("utf8");
      client.frags = [];
      onMessage(client, text);
    }
  }
}

// ---------- Комнаты ----------
function makeCode() {
  const abc = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  for (;;) {
    let s = "";
    for (let i = 0; i < 5; i++) s += abc[Math.floor(Math.random() * abc.length)];
    if (!rooms.has(s)) return s;
  }
}

function players(room) {
  return [...room.clients.values()].map((c) => ({ id: c.id, name: c.name, tag: c.tag, host: c === room.host }));
}

function broadcastLobby(room) {
  const msg = JSON.stringify({ op: "lobby", room: room.code, players: players(room), started: room.started });
  for (const c of room.clients.values()) sendRaw(c, msg);
}

function onMessage(client, text) {
  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  const room = client.room;
  switch (m.op) {
    case "create": {
      if (room) return;
      const r = { code: makeCode(), host: client, clients: new Map(), started: false };
      r.clients.set(client.id, client);
      rooms.set(r.code, r);
      client.room = r;
      client.name = String(m.name || "Хост").slice(0, 20);
      send(client, { op: "created", room: r.code, id: client.id, host: client.id });
      broadcastLobby(r);
      break;
    }
    case "join": {
      if (room) return;
      const r = rooms.get(String(m.room || "").toUpperCase().trim());
      if (!r) return send(client, { op: "error", text: "Комната не найдена" });
      if (r.started) return send(client, { op: "error", text: "Игра в этой комнате уже началась" });
      if (r.clients.size >= MAX_PLAYERS) return send(client, { op: "error", text: "Комната заполнена" });
      r.clients.set(client.id, client);
      client.room = r;
      client.name = String(m.name || "Игрок").slice(0, 20);
      send(client, { op: "joined", room: r.code, id: client.id, host: r.host.id });
      broadcastLobby(r);
      break;
    }
    case "pick": {
      if (!room || room.started) return;
      const tag = String(m.tag || "");
      for (const c of room.clients.values()) if (c !== client && c.tag === tag && tag !== "") return send(client, { op: "error", text: "Эта страна уже занята" });
      client.tag = tag;
      broadcastLobby(room);
      break;
    }
    case "start": {
      if (!room || room.host !== client || room.started) return;
      room.started = true;
      const msg = JSON.stringify({ op: "start", players: players(room) });
      for (const c of room.clients.values()) sendRaw(c, msg);
      break;
    }
    case "cmd": {
      if (!room || client === room.host) return;
      send(room.host, { op: "cmd", from: client.id, tag: client.tag, data: m.data });
      break;
    }
    case "state": {
      // Состояние мира от хоста — всем остальным без разбора содержимого.
      if (!room || room.host !== client) return;
      for (const c of room.clients.values()) if (c !== client) sendRaw(c, text);
      break;
    }
    case "to": {
      if (!room || room.host !== client) return;
      const c = room.clients.get(Number(m.id));
      if (c) send(c, { op: "msg", data: m.data });
      break;
    }
    case "ping":
      send(client, { op: "pong", t: m.t });
      break;
  }
}

function onClose(client) {
  if (client.closed) return;
  client.closed = true;
  const room = client.room;
  if (!room) return;
  room.clients.delete(client.id);
  if (room.host === client) {
    for (const c of room.clients.values()) {
      send(c, { op: "closed", reason: "Хост покинул игру" });
      c.room = null;
    }
    rooms.delete(room.code);
    return;
  }
  send(room.host, { op: "left", id: client.id, tag: client.tag });
  if (room.clients.size === 0) rooms.delete(room.code);
  else broadcastLobby(room);
}

// Пинг каждые 25 с: держит соединение через прокси Render и отсекает «мёртвых».
setInterval(() => {
  for (const r of rooms.values()) {
    for (const c of r.clients.values()) {
      if (!c.alive) { c.socket.destroy(); continue; }
      c.alive = false;
      if (!c.socket.destroyed) c.socket.write(frame(0x9, Buffer.alloc(0)));
    }
  }
}, 25000);

server.listen(PORT, () => console.log("WarSENSIA relay on port " + PORT));
