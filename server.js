// Relais de salons pour Labyrinthe.
//
// Rôle : faire passer les messages entre les joueurs d'un même salon, sans rien comprendre au jeu.
// L'hôte (pair 1) crée un salon et reçoit un code de 6 caractères ; les autres le rejoignent avec ce code.
// Tout le monde se connecte au relais en WebSocket (sortant), donc ça marche derrière une box, en 4G, etc.
//
// Lancement : npm install && npm start   (port : variable PORT, 8787 par défaut)
"use strict";
const http = require("http");
const crypto = require("crypto");
const { WebSocketServer } = require("ws");

const PORT = parseInt(process.env.PORT || "8787", 10);
const MAX_ROOMS = parseInt(process.env.MAX_ROOMS || "500", 10);
const MAX_PLAYERS_LIMIT = 16;                          // plafond, quoi que demande l'hôte
const MAX_MESSAGE = 1 << 20;                           // 1 Mo par message
const MAX_BYTES_PER_SEC = parseInt(process.env.MAX_BYTES_PER_SEC || String(600 * 1024), 10); // par connexion
const PING_EVERY_MS = 5000;                            // ping de maintien (et mesure de la latence de chaque joueur, affichée dans la liste des salons)
const MAX_LISTED = 30;                                 // salons montrés dans la liste
const MAX_UNRELIABLE_BACKLOG = 20 * 1024;              // octets en attente par destinataire : au-delà, on jette voix et positions (périmées)
const T_RELIABLE = 2;
const ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";   // sans 0, O, 1, I (dictée facile)
const T_DATA = 1;

/** code -> { host, clients: Map(id -> ws), nextId, max, refuse, created } */
const rooms = new Map();
const stats = { started: Date.now(), roomsCreated: 0, joins: 0, bytes: 0, packets: 0, dropped: 0 };

function newCode() {
  for (let attempt = 0; attempt < 50; attempt++) {
    let code = "";
    const bytes = crypto.randomBytes(6);
    for (let i = 0; i < 6; i++) code += ALPHABET[bytes[i] & 31];
    if (!rooms.has(code)) return code;
  }
  return null;
}

/** Nom affiché dans la liste : propre, court, jamais vide. */
function cleanName(raw) {
  const t = String(raw == null ? "" : raw).replace(/[\u0000-\u001f\u007f]/g, " ").replace(/\s+/g, " ").trim().slice(0, 20);
  return t || "Joueur";
}

/** Les salons ouverts aux nouveaux joueurs (pas ceux dont la partie a commencé), les plus récents d'abord. */
function listRooms() {
  const out = [];
  for (const [code, room] of rooms) {
    if (room.refuse) continue;
    const players = room.clients.size + 1;
    out.push({
      code,
      name: room.name,
      players,
      max: room.max,
      full: players >= room.max,
      rtt: room.host.rtt >= 0 ? room.host.rtt : -1,   // latence de l'hôte jusqu'au relais (ms)
      created: room.created,
    });
  }
  out.sort((a, b) => b.created - a.created);
  return out.slice(0, MAX_LISTED).map(({ created, ...rest }) => rest);
}

function sendJson(ws, obj) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

function frame(from, mode, channel, payload) {
  const head = Buffer.alloc(7);
  head.writeUInt8(T_DATA, 0);
  head.writeInt32LE(from, 1);
  head.writeUInt8(mode, 5);
  head.writeUInt8(channel, 6);
  return Buffer.concat([head, payload]);
}

function closeRoom(code, reason) {
  const room = rooms.get(code);
  if (!room) return;
  rooms.delete(code);
  for (const ws of room.clients.values()) {
    ws.room = null;
    sendJson(ws, { t: "host_left" });
    ws.close(1000, reason || "host_left");
  }
}

function leave(ws) {
  const code = ws.room;
  if (!code) return;
  ws.room = null;
  const room = rooms.get(code);
  if (!room) return;
  if (ws.peerId === 1) {
    closeRoom(code, "host_left");
  } else {
    room.clients.delete(ws.peerId);
    sendJson(room.host, { t: "peer_left", id: ws.peerId });
  }
}

function handleText(ws, text) {
  let msg;
  try { msg = JSON.parse(text); } catch (e) { return; }
  switch (msg.t) {
    case "host": {
      if (ws.room) return;
      if (rooms.size >= MAX_ROOMS) { sendJson(ws, { t: "error", m: "Le relais est plein, réessaie plus tard." }); return; }
      const code = newCode();
      if (!code) { sendJson(ws, { t: "error", m: "Impossible de créer un salon." }); return; }
      const max = Math.max(2, Math.min(MAX_PLAYERS_LIMIT, parseInt(msg.max || "8", 10) || 8));
      rooms.set(code, { host: ws, name: cleanName(msg.name), clients: new Map(), nextId: 2, max, refuse: false, created: Date.now() });
      ws.room = code; ws.peerId = 1;
      stats.roomsCreated++;
      sendJson(ws, { t: "hosted", code, id: 1 });
      break;
    }
    case "join": {
      if (ws.room) return;
      const code = String(msg.code || "").trim().toUpperCase();
      const room = rooms.get(code);
      if (!room) { sendJson(ws, { t: "error", m: "Salon introuvable. Vérifie le code." }); return; }
      if (room.refuse) { sendJson(ws, { t: "error", m: "La partie a déjà commencé." }); return; }
      if (room.clients.size + 1 >= room.max) { sendJson(ws, { t: "error", m: "Le salon est complet." }); return; }
      const id = room.nextId++;
      room.clients.set(id, ws);
      ws.room = code; ws.peerId = id;
      stats.joins++;
      sendJson(ws, { t: "joined", id });
      sendJson(room.host, { t: "peer_joined", id });
      break;
    }
    case "ping": {
      sendJson(ws, { t: "pong", n: msg.n });
      break;
    }
    case "list": {
      // Liste des salons ouverts ; `n` est renvoyé tel quel pour que le joueur mesure son propre ping.
      sendJson(ws, { t: "rooms", n: msg.n, rooms: listRooms() });
      break;
    }
    case "name": {
      const room = ws.room && rooms.get(ws.room);
      if (room && ws.peerId === 1) room.name = cleanName(msg.name);
      break;
    }
    case "refuse": {
      const room = ws.room && rooms.get(ws.room);
      if (room && ws.peerId === 1) room.refuse = !!msg.v;
      break;
    }
    case "kick": {
      const room = ws.room && rooms.get(ws.room);
      if (room && ws.peerId === 1) {
        const target = room.clients.get(parseInt(msg.id, 10));
        if (target) target.close(1000, "kicked");
      }
      break;
    }
    default: break;
  }
}

function handleData(ws, buf) {
  const room = ws.room && rooms.get(ws.room);
  if (!room || buf.length < 7 || buf.readUInt8(0) !== T_DATA) return;
  const target = buf.readInt32LE(1);
  const mode = buf.readUInt8(5);
  const channel = buf.readUInt8(6);
  const payload = buf.subarray(7);
  const out = frame(ws.peerId, mode, channel, payload);
  stats.packets++; stats.bytes += buf.length;
  const everyone = [room.host, ...room.clients.values()];
  if (target > 0) {
    const dest = target === 1 ? room.host : room.clients.get(target);
    if (dest && dest !== ws && dest.readyState === dest.OPEN) deliver(dest, out, mode);
  } else {
    const excluded = target < 0 ? -target : 0;
    for (const dest of everyone) {
      if (dest === ws || dest.peerId === excluded || dest.readyState !== dest.OPEN) continue;
      deliver(dest, out, mode);
    }
  }
}

// Un destinataire lent (connexion qui rame) : on n'empile pas la voix derrière, elle arriverait des secondes trop tard.
function deliver(dest, out, mode) {
  if (mode !== T_RELIABLE && dest.bufferedAmount > MAX_UNRELIABLE_BACKLOG) { stats.dropped++; return; }
  dest.send(out, { binary: true, compress: false });
}

const server = http.createServer((req, res) => {
  if (req.url === "/stats") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ rooms: rooms.size, uptimeSec: Math.round((Date.now() - stats.started) / 1000), ...stats }));
    return;
  }
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Labyrinthe relay : OK\n");
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MESSAGE, perMessageDeflate: false });

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.rtt = -1;
  ws.pingSent = 0;
  if (ws._socket && ws._socket.setNoDelay) ws._socket.setNoDelay(true);   // pas d'attente avant d'envoyer les petits paquets
  ws.room = null;
  ws.peerId = 0;
  ws.windowStart = Date.now();
  ws.windowBytes = 0;
  ws.on("pong", () => { ws.isAlive = true; if (ws.pingSent) ws.rtt = Date.now() - ws.pingSent; });
  ws.on("message", (data, isBinary) => {
    // Limite de débit par connexion (protège le relais d'un client qui inonde).
    const now = Date.now();
    if (now - ws.windowStart >= 1000) { ws.windowStart = now; ws.windowBytes = 0; }
    ws.windowBytes += data.length;
    if (ws.windowBytes > MAX_BYTES_PER_SEC) return;
    if (isBinary) handleData(ws, Buffer.isBuffer(data) ? data : Buffer.from(data));
    else handleText(ws, data.toString());
  });
  ws.on("close", () => leave(ws));
  ws.on("error", () => leave(ws));
});

// Garde en vie les connexions actives et enlève celles qui ne répondent plus.
const pinger = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.pingSent = Date.now();
    ws.ping();
  }
}, PING_EVERY_MS);
wss.on("close", () => clearInterval(pinger));

if (require.main === module) {
  server.listen(PORT, () => console.log(`Relais Labyrinthe prêt sur le port ${PORT}`));
}
module.exports = { server, wss, rooms };