const { WebSocketServer } = require('ws');
const port = process.env.PORT || 8080;
const wss = new WebSocketServer({ port });

let nextId = 1;
const rooms = new Map();

function broadcast(room, msg, except) {
  const r = rooms.get(room);
  if (!r) return;
  const data = JSON.stringify(msg);
  for (const client of r.clients) {
    if (client !== except && client.readyState === 1) client.send(data);
  }
}

wss.on('connection', (ws) => {
  ws.id = String(nextId++);
  ws.room = null;
  ws.send(JSON.stringify({ type: 'welcome', id: ws.id }));

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === 'ping') {
      ws.send(JSON.stringify({ type: 'pong', t: msg.t }));
      return;
    }

    if (msg.type === 'join' && msg.room) {
      ws.room = String(msg.room);
      if (!rooms.has(ws.room)) rooms.set(ws.room, { clients: new Set(), startTime: Date.now(), ready: new Set(), ended: false });
      const r = rooms.get(ws.room);
      r.clients.add(ws);
      ws.send(JSON.stringify({ type: 'match', remainingMs: Math.max(0, 360000 - (Date.now() - r.startTime)), ended: r.ended }));
      broadcast(ws.room, { type: 'join', id: ws.id, ship: msg.ship || 0, name: msg.name || 'Pilot' }, ws);
      return;
    }

    if (!ws.room) return;
    const r = rooms.get(ws.room);
    if (msg.type === 'ready' && r && r.ended) {
      r.ready.add(ws.id);
      if (r.ready.size >= r.clients.size) {
        r.startTime = Date.now();
        r.ended = false;
        r.ready.clear();
        broadcast(ws.room, { type: 'match_start', remainingMs: 360000 });
      } else {
        broadcast(ws.room, { type: 'ready_state', readyCount: r.ready.size, total: r.clients.size });
      }
      return;
    }
    msg.id = ws.id;
    broadcast(ws.room, msg, ws);
  });

  ws.on('close', () => {
    if (ws.room && rooms.has(ws.room)) {
      const r = rooms.get(ws.room);
      r.clients.delete(ws);
      r.ready.delete(ws.id);
      broadcast(ws.room, { type: 'leave', id: ws.id }, ws);
      if (r.clients.size === 0) rooms.delete(ws.room);
    }
  });
});

setInterval(() => {
  const now = Date.now();
  for (const [name, r] of rooms) {
    if (!r.ended && now - r.startTime >= 360000) {
      r.ended = true;
      r.ready.clear();
      broadcast(name, { type: 'match_end' });
    }
  }
}, 1000);

console.log(`Starflight WebSocket server listening on port ${port}`);
