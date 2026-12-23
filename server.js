const { WebSocketServer } = require('ws');
const port = process.env.PORT || 8080;
const wss = new WebSocketServer({ port });

let nextId = 1;
const rooms = new Map();

function broadcast(room, msg, except) {
  const set = rooms.get(room);
  if (!set) return;
  const data = JSON.stringify(msg);
  for (const client of set) {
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
      if (!rooms.has(ws.room)) rooms.set(ws.room, new Set());
      rooms.get(ws.room).add(ws);
      broadcast(ws.room, { type: 'join', id: ws.id, ship: msg.ship || 0 }, ws);
      return;
    }

    if (!ws.room) return;
    msg.id = ws.id;
    broadcast(ws.room, msg, ws);
  });

  ws.on('close', () => {
    if (ws.room && rooms.has(ws.room)) {
      rooms.get(ws.room).delete(ws);
      broadcast(ws.room, { type: 'leave', id: ws.id }, ws);
      if (rooms.get(ws.room).size === 0) rooms.delete(ws.room);
    }
  });
});

console.log(`Starflight WebSocket server listening on port ${port}`);
