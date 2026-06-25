// RadioNet WebSocket Sinyal Sunucusu
// Deploy: Railway / Render / Fly.io (ücretsiz)
// Başlat: node server.js

const WebSocket = require('ws');
const http = require('http');

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  if (req.url === '/health') { res.end(JSON.stringify({ ok: true, rooms: Object.keys(rooms).length })); return; }
  res.end('RadioNet Signal Server v2.0');
});

const wss = new WebSocket.Server({ server });

// rooms[freq] = Set of { ws, id, nick, lat, lon, txing }
const rooms = {};

function broadcast(freq, data, excludeWs = null) {
  const room = rooms[freq];
  if (!room) return;
  const msg = JSON.stringify(data);
  room.forEach(peer => {
    if (peer.ws !== excludeWs && peer.ws.readyState === WebSocket.OPEN) {
      peer.ws.send(msg);
    }
  });
}

function getRoomList(freq) {
  const room = rooms[freq];
  if (!room) return [];
  return [...room].map(p => ({ id: p.id, nick: p.nick, lat: p.lat, lon: p.lon, txing: p.txing }));
}

wss.on('connection', (ws) => {
  let myFreq = null;
  let myId = null;
  let myNick = 'UNKNOWN';
  let myLat = null, myLon = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === 'join') {
      myFreq = String(parseFloat(msg.freq).toFixed(4));
      myId   = msg.id || Math.random().toString(36).slice(2, 8).toUpperCase();
      myNick = msg.nick || myId;
      myLat  = msg.lat || null;
      myLon  = msg.lon || null;

      if (!rooms[myFreq]) rooms[myFreq] = new Set();
      rooms[myFreq].add({ ws, id: myId, nick: myNick, lat: myLat, lon: myLon, txing: false });

      // Confirm join
      ws.send(JSON.stringify({ type: 'joined', id: myId, freq: myFreq }));
      // Send current peer list
      ws.send(JSON.stringify({ type: 'peers', peers: getRoomList(myFreq).filter(p => p.id !== myId) }));
      // Announce to others
      broadcast(myFreq, { type: 'peer_join', peer: { id: myId, nick: myNick, lat: myLat, lon: myLon } }, ws);
      console.log(`[+] ${myNick} joined ${myFreq} MHz (${[...rooms[myFreq]].length} peers)`);
    }

    else if (msg.type === 'offer' || msg.type === 'answer' || msg.type === 'ice') {
      // P2P signaling — relay to target peer
      const room = rooms[myFreq];
      if (!room) return;
      room.forEach(peer => {
        if (peer.id === msg.to && peer.ws.readyState === WebSocket.OPEN) {
          peer.ws.send(JSON.stringify({ ...msg, from: myId }));
        }
      });
    }

    else if (msg.type === 'ptt_start' || msg.type === 'ptt_stop') {
      // PTT status broadcast
      const room = rooms[myFreq];
      if (!room) return;
      room.forEach(peer => { if (peer.id === myId) peer.txing = (msg.type === 'ptt_start'); });
      broadcast(myFreq, { type: msg.type, from: myId, nick: myNick }, ws);
    }

    else if (msg.type === 'location') {
      myLat = msg.lat; myLon = msg.lon;
      const room = rooms[myFreq];
      if (!room) return;
      room.forEach(peer => { if (peer.id === myId) { peer.lat = myLat; peer.lon = myLon; } });
      broadcast(myFreq, { type: 'location', from: myId, nick: myNick, lat: myLat, lon: myLon }, ws);
    }
  });

  ws.on('close', () => {
    if (!myFreq || !rooms[myFreq]) return;
    rooms[myFreq].forEach(peer => { if (peer.ws === ws) rooms[myFreq].delete(peer); });
    broadcast(myFreq, { type: 'peer_leave', id: myId, nick: myNick });
    if (rooms[myFreq].size === 0) delete rooms[myFreq];
    console.log(`[-] ${myNick} left ${myFreq} MHz`);
  });

  ws.on('error', () => {});
});

const PORT = process.env.PORT || 8765;
server.listen(PORT, () => console.log(`RadioNet Signal Server çalışıyor: ws://localhost:${PORT}`));
