const express = require('express');
const { WebSocketServer } = require('ws');
const http = require('http');
const { v4: uuidv4 } = require('uuid');
const path = require('path');
const db = require('./db');

const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

app.use(express.json({ limit: '2mb' }));
app.use(express.static(path.join(__dirname, 'public')));

// ── Devices ──────────────────────────────────────────────────────────────────

app.post('/api/devices', (req, res) => {
  const id = uuidv4();
  db.prepare('INSERT INTO devices (id) VALUES (?)').run(id);
  res.json({ id });
});

// ── Profiles ─────────────────────────────────────────────────────────────────

app.get('/api/devices/:deviceId/profiles', (req, res) => {
  const rows = db.prepare(
    'SELECT id, name, created_at FROM profiles WHERE device_id = ? ORDER BY created_at'
  ).all(req.params.deviceId);
  res.json(rows);
});

app.post('/api/devices/:deviceId/profiles', (req, res) => {
  const { name } = req.body;
  if (!name) return res.status(400).json({ error: 'name required' });
  const id = 'p_' + Date.now();
  db.prepare('INSERT INTO profiles (id, device_id, name) VALUES (?, ?, ?)').run(id, req.params.deviceId, name);
  db.prepare('INSERT INTO album_state (profile_id, state) VALUES (?, ?)').run(id, '{}');
  res.json({ id, name });
});

app.patch('/api/profiles/:profileId', (req, res) => {
  const { name } = req.body;
  db.prepare('UPDATE profiles SET name = ? WHERE id = ?').run(name, req.params.profileId);
  res.json({ ok: true });
});

app.delete('/api/profiles/:profileId', (req, res) => {
  const { profileId } = req.params;
  db.prepare('DELETE FROM profiles WHERE id = ?').run(profileId);
  db.prepare('DELETE FROM album_state WHERE profile_id = ?').run(profileId);
  db.prepare('DELETE FROM daily_history WHERE profile_id = ?').run(profileId);
  res.json({ ok: true });
});

// ── Album state ───────────────────────────────────────────────────────────────

app.get('/api/album/:profileId', (req, res) => {
  const row = db.prepare('SELECT state FROM album_state WHERE profile_id = ?').get(req.params.profileId);
  try { res.json(JSON.parse(row?.state || '{}')); } catch { res.json({}); }
});

app.put('/api/album/:profileId', (req, res) => {
  const state = JSON.stringify(req.body);
  db.prepare(
    'INSERT OR REPLACE INTO album_state (profile_id, state, updated_at) VALUES (?, ?, datetime("now"))'
  ).run(req.params.profileId, state);
  res.json({ ok: true });
});

// ── History ───────────────────────────────────────────────────────────────────

app.get('/api/history/:profileId', (req, res) => {
  const rows = db.prepare(
    'SELECT date, count FROM daily_history WHERE profile_id = ? ORDER BY date'
  ).all(req.params.profileId);
  const hist = {};
  rows.forEach(r => { hist[r.date] = r.count; });
  res.json(hist);
});

app.put('/api/history/:profileId', (req, res) => {
  const { date, count } = req.body;
  db.prepare(
    'INSERT OR REPLACE INTO daily_history (profile_id, date, count) VALUES (?, ?, ?)'
  ).run(req.params.profileId, date, count);
  res.json({ ok: true });
});

app.delete('/api/history/:profileId', (req, res) => {
  db.prepare('DELETE FROM daily_history WHERE profile_id = ?').run(req.params.profileId);
  res.json({ ok: true });
});

// ── WebSocket rooms ───────────────────────────────────────────────────────────

// rooms: Map<code, { profileId, clients: Set<ws>, deleteTimer? }>
const rooms = new Map();


function genCode() {
  return Math.random().toString(36).slice(2, 8).toUpperCase();
}

function getProfileState(profileId) {
  const row = db.prepare('SELECT state FROM album_state WHERE profile_id = ?').get(profileId);
  try { return JSON.parse(row?.state || '{}'); } catch { return {}; }
}

function saveProfileState(profileId, state) {
  db.prepare(
    'INSERT OR REPLACE INTO album_state (profile_id, state, updated_at) VALUES (?, ?, datetime("now"))'
  ).run(profileId, JSON.stringify(state));
}

wss.on('connection', (ws) => {
  let currentRoom = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === 'create') {
      let code;
      do { code = genCode(); } while (rooms.has(code));
      rooms.set(code, { profileId: msg.profileId, clients: new Set([ws]) });
      currentRoom = code;
      ws.send(JSON.stringify({ type: 'created', code }));
    }

    else if (msg.type === 'join') {
      const room = rooms.get(msg.code);
      if (!room) {
        ws.send(JSON.stringify({ type: 'error', message: 'Sala no encontrada' }));
        return;
      }
      // Cancel pending deletion if the creator is reconnecting
      if (room.deleteTimer) { clearTimeout(room.deleteTimer); delete room.deleteTimer; }
      if (room.clients.size >= 2) {
        ws.send(JSON.stringify({ type: 'error', message: 'La sala ya tiene 2 personas' }));
        return;
      }
      room.clients.add(ws);
      currentRoom = msg.code;
      const state = getProfileState(room.profileId);
      ws.send(JSON.stringify({ type: 'joined', code: msg.code, state }));
      room.clients.forEach(c => {
        if (c !== ws && c.readyState === 1) {
          c.send(JSON.stringify({ type: 'partner_joined' }));
        }
      });
    }

    else if (msg.type === 'sticker') {
      const room = rooms.get(currentRoom);
      if (!room) return;
      const state = getProfileState(room.profileId);
      if (msg.value === 0) delete state[msg.key];
      else state[msg.key] = msg.value;
      saveProfileState(room.profileId, state);
      room.clients.forEach(c => {
        if (c !== ws && c.readyState === 1) {
          c.send(JSON.stringify({ type: 'sticker', key: msg.key, value: msg.value }));
        }
      });
    }

    else if (msg.type === 'ping') {
      ws.send(JSON.stringify({ type: 'pong' }));
    }

    else if (msg.type === 'leave') {
      leaveRoom(true);
    }
  });

  ws.on('close', () => leaveRoom(false));

  function leaveRoom(intentional) {
    if (!currentRoom) return;
    const code = currentRoom;
    const room = rooms.get(code);
    currentRoom = null;
    if (!room) return;
    room.clients.delete(ws);
    if (room.clients.size === 0) {
      if (intentional) {
        // Explicit leave: delete room immediately
        rooms.delete(code);
      } else {
        // Connection dropped: keep room alive 90s so the client can reconnect
        room.deleteTimer = setTimeout(() => rooms.delete(code), 90000);
      }
    } else {
      room.clients.forEach(c => {
        if (c.readyState === 1) c.send(JSON.stringify({ type: 'partner_left' }));
      });
    }
  }
});

// Global error handler — prevents uncaught exceptions from crashing the server
app.use((err, req, res, next) => {
  console.error('Express error:', err.message, err.stack);
  res.status(500).json({ error: err.message });
});

process.on('uncaughtException', err => console.error('uncaughtException:', err));
process.on('unhandledRejection', reason => console.error('unhandledRejection:', reason));

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Figuritas Mundial server on port ${PORT}`));
