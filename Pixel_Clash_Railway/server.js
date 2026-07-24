'use strict';

const path = require('path');
const http = require('http');
const express = require('express');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  transports: ['websocket', 'polling'],
  pingInterval: 10000,
  pingTimeout: 20000,
  maxHttpBufferSize: 256 * 1024,
  perMessageDeflate: false,
  cors: { origin: true, methods: ['GET', 'POST'] }
});

const PORT = Number(process.env.PORT) || 3000;
const MAX_PLAYERS = 6;
const ROOM_TTL_MS = 30 * 60 * 1000;
const rooms = new Map();

app.disable('x-powered-by');
app.get('/health', (_req, res) => res.status(200).json({ ok: true, rooms: rooms.size }));
app.use(express.static(__dirname, {
  extensions: ['html'],
  etag: true,
  maxAge: '1h',
  setHeaders(res, filePath) {
    if (filePath.endsWith('.html')) res.setHeader('Cache-Control', 'no-cache');
  }
}));
app.get('*', (_req, res) => res.sendFile(path.join(__dirname, 'index.html')));

function cleanCode(value) {
  return String(value || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 4);
}
function cleanName(value) {
  return String(value || 'JUGADOR').replace(/[<>]/g, '').trim().slice(0, 18) || 'JUGADOR';
}
function roomInfo(code) {
  return rooms.get(code);
}
function removeFromRoom(socket, notify = true) {
  const code = socket.data.roomCode;
  if (!code) return;
  const room = rooms.get(code);
  socket.data.roomCode = '';
  if (!room) return;
  room.players.delete(socket.id);
  room.updatedAt = Date.now();
  try { socket.leave(code); } catch (_) {}
  if (notify) socket.to(code).emit('peer-left', { id: socket.id, players: room.players.size });
  if (room.players.size === 0) rooms.delete(code);
}
function ackSafe(ack, payload) {
  if (typeof ack === 'function') ack(payload);
}

io.on('connection', socket => {
  socket.data.roomCode = '';

  socket.on('create-room', (payload = {}, ack) => {
    removeFromRoom(socket);
    const code = cleanCode(payload.code);
    if (code.length !== 4) return ackSafe(ack, { ok: false, error: 'Código inválido.' });
    if (rooms.has(code)) return ackSafe(ack, { ok: false, error: 'Ese código ya existe. Intenta otra vez.' });

    const room = {
      code,
      maxPlayers: Math.min(MAX_PLAYERS, Math.max(2, Number(payload.maxPlayers) || MAX_PLAYERS)),
      players: new Map(),
      createdAt: Date.now(),
      updatedAt: Date.now()
    };
    room.players.set(socket.id, { name: cleanName(payload.name), memberId: String(payload.memberId || '') });
    rooms.set(code, room);
    socket.join(code);
    socket.data.roomCode = code;
    ackSafe(ack, { ok: true, code, players: 1, maxPlayers: room.maxPlayers });
  });

  socket.on('join-room', (payload = {}, ack) => {
    removeFromRoom(socket);
    const code = cleanCode(payload.code);
    const room = roomInfo(code);
    if (!room) return ackSafe(ack, { ok: false, error: 'La sala no existe o ya terminó.' });
    if (room.players.size >= room.maxPlayers) return ackSafe(ack, { ok: false, error: 'La sala está llena.' });

    room.players.set(socket.id, { name: cleanName(payload.name), memberId: String(payload.memberId || '') });
    room.updatedAt = Date.now();
    socket.join(code);
    socket.data.roomCode = code;
    socket.to(code).emit('peer-joined', { id: socket.id, players: room.players.size });
    ackSafe(ack, { ok: true, code, players: room.players.size, maxPlayers: room.maxPlayers });
  });

  socket.on('relay', payload => {
    const code = socket.data.roomCode;
    if (!code || !payload || cleanCode(payload.room) !== code) return;
    const room = rooms.get(code);
    if (!room || !room.players.has(socket.id)) return;
    room.updatedAt = Date.now();
    socket.to(code).volatile.emit('relay', payload.data);
  });

  socket.on('leave-room', () => removeFromRoom(socket));
  socket.on('disconnect', () => removeFromRoom(socket));
});

setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (room.players.size === 0 || now - room.updatedAt > ROOM_TTL_MS) {
      io.in(code).disconnectSockets(true);
      rooms.delete(code);
    }
  }
}, 60_000).unref();

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Pixel Clash online activo en puerto ${PORT}`);
});
