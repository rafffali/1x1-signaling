/**
 * 1x1 Signaling Server — Standalone (Node.js + CommonJS)
 * Déployable sur Render, Railway, Fly.io, etc.
 */
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 3001;
const CODE_TTL_MS = 5 * 60 * 1000; // 5 minutes
const CODE_DIGITS = 6;
const STUN_URLS = ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302'];

// ── Génération de code unique 6 chiffres ─────────────────────────────────────
function generateCode(existing) {
  const max = 10 ** CODE_DIGITS;
  let code;
  do {
    code = String(Math.floor(Math.random() * max)).padStart(CODE_DIGITS, '0');
  } while (existing.has(code));
  return code;
}

// ── État du serveur ───────────────────────────────────────────────────────────
const connections = new Map(); // peerId → WebSocket
const rooms = new Map();       // code   → { code, creatorId, joinerId, createdAt }

// ── Serveur HTTP + WebSocket ──────────────────────────────────────────────────
const httpServer = http.createServer((req, res) => {
  // Health check pour Render / Railway
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({
      status: 'ok',
      rooms: rooms.size,
      peers: connections.size,
    }));
    return;
  }
  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({ server: httpServer, path: '/signal' });

wss.on('connection', (ws) => {
  const peerId = randomUUID();
  connections.set(peerId, ws);
  send(ws, { type: 'welcome', peerId });

  ws.on('message', (data) => {
    try {
      const msg = JSON.parse(data.toString());
      handleMessage(peerId, ws, msg);
    } catch {
      send(ws, { type: 'error', reason: 'invalid-json' });
    }
  });

  ws.on('close', () => {
    connections.delete(peerId);
    // Nettoyer les salles créées par ce peer (non encore rejointes)
    for (const [code, room] of rooms.entries()) {
      if (room.creatorId === peerId && room.joinerId === null) {
        rooms.delete(code);
      }
    }
  });
});

function handleMessage(peerId, ws, msg) {
  if (msg.type === 'create-room') {
    const code = generateCode(new Set(rooms.keys()));
    rooms.set(code, { code, creatorId: peerId, joinerId: null, createdAt: Date.now() });
    send(ws, { type: 'room-created', code, peerId });
    return;
  }

  if (msg.type === 'join-room') {
    const room = rooms.get(msg.code);
    if (!room) { send(ws, { type: 'error', reason: 'room-not-found' }); return; }
    if (Date.now() - room.createdAt > CODE_TTL_MS) {
      rooms.delete(msg.code);
      send(ws, { type: 'error', reason: 'code-expired' });
      return;
    }
    if (room.joinerId !== null) { send(ws, { type: 'error', reason: 'room-full' }); return; }
    const creatorWs = connections.get(room.creatorId);
    if (!creatorWs) {
      rooms.delete(msg.code);
      send(ws, { type: 'error', reason: 'peer-disconnected' });
      return;
    }
    room.joinerId = peerId;
    send(ws,        { type: 'room-joined',  remotePeerId: room.creatorId, role: 'initiator', stunUrls: STUN_URLS });
    send(creatorWs, { type: 'peer-joined',  remotePeerId: peerId,         role: 'responder', stunUrls: STUN_URLS });
    return;
  }

  if (msg.type === 'relay') {
    const targetWs = connections.get(msg.to);
    if (!targetWs) { send(ws, { type: 'error', reason: 'target-not-found' }); return; }
    send(targetWs, { type: 'relay', from: peerId, payload: msg.payload });
    return;
  }
}

function send(ws, msg) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(msg));
  }
}

// Nettoyage périodique des salles expirées
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    if (now - room.createdAt > CODE_TTL_MS) rooms.delete(code);
  }
}, 60_000);

// UUID simple sans dépendance crypto
function randomUUID() {
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = Math.random() * 16 | 0;
    return (c === 'x' ? r : (r & 0x3 | 0x8)).toString(16);
  });
}

httpServer.listen(PORT, () => {
  console.log(`✅ 1x1 Signaling Server — port ${PORT}`);
  console.log(`   WebSocket : ws://0.0.0.0:${PORT}/signal`);
  console.log(`   Health    : http://0.0.0.0:${PORT}/health`);
});
