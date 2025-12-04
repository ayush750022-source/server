// server.js
const express = require('express');
const path = require('path');
const fs = require('fs');
const http = require('http');
const WebSocket = require('ws');

const LEADERBOARD_FILE = path.join(__dirname, 'leaderboard.json');
if (!fs.existsSync(LEADERBOARD_FILE)) fs.writeFileSync(LEADERBOARD_FILE, JSON.stringify([]));

function readLeaderboard(){
  try { return JSON.parse(fs.readFileSync(LEADERBOARD_FILE,'utf8')||'[]'); }
  catch(e){ return []; }
}
function writeLeaderboard(data){
  try { fs.writeFileSync(LEADERBOARD_FILE, JSON.stringify(data, null, 2)); } catch(e){}
}

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname,'public')));

// simple leaderboard API (public)
app.get('/api/leaderboard', (req, res) => {
  const data = readLeaderboard().sort((a,b)=>b.score - a.score).slice(0,50);
  res.json(data);
});

// http + ws
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// rooms: { roomId: { passcode, hostId, players: {clientId:{ws,name,score}}, time, timerStartedAt, remaining } }
const rooms = new Map();

function send(ws, type, payload){ ws.send(JSON.stringify({type, payload})); }
function broadcastRoom(room, type, payload){
  for (const p of Object.values(room.players || {})){
    try { p.ws.send(JSON.stringify({type, payload})); } catch(e){}
  }
}

wss.on('connection', (ws) => {
  ws.id = Math.random().toString(36).slice(2,10);

  ws.on('message', (msg) => {
    let m;
    try { m = JSON.parse(msg); } catch(e){ return; }
    const {type, payload} = m;

    // CREATE ROOM
    if (type === 'createRoom'){
      const {roomId, passcode, name, timeSec} = payload;
      if (!roomId || rooms.has(roomId)){
        return send(ws, 'error', 'room_exists_or_invalid');
      }
      const room = {
        passcode: String(passcode||''),
        hostId: ws.id,
        players: {},
        timeSec: Number(timeSec) || 10,
        started: false
      };
      room.players[ws.id] = { ws, name: String(name||'Host'), score: 0 };
      rooms.set(roomId, room);
      ws.roomId = roomId;
      send(ws, 'roomCreated', { roomId, host: true, roomState: { timeSec: room.timeSec, players: getPlayersPublic(room) }});
    }

    // JOIN ROOM
    if (type === 'joinRoom'){
      const {roomId, passcode, name} = payload;
      if (!roomId || !rooms.has(roomId)) return send(ws, 'error', 'room_not_found');
      const room = rooms.get(roomId);
      if (String(room.passcode) !== String(passcode)) return send(ws,'error','invalid_passcode');
      if (Object.keys(room.players).length >= 2) return send(ws,'error','room_full');
      if (room.started) return send(ws,'error','game_already_started');
      room.players[ws.id] = { ws, name: String(name||'Guest'), score: 0 };
      ws.roomId = roomId;
      // notify both
      broadcastRoom(room, 'playerJoined', { players: getPlayersPublic(room) });
      // send caller confirmation
      send(ws, 'joined', { roomId, host: ws.id===room.hostId, roomState: { timeSec: room.timeSec, players: getPlayersPublic(room) }});
    }

    // START match (host)
    if (type === 'startMatch'){
      const {roomId, by} = payload;
      if (!rooms.has(roomId)) return send(ws,'error','room_not_found');
      const room = rooms.get(roomId);
      if (room.hostId !== ws.id) return send(ws,'error','only_host_can_start');
      if (room.started) return send(ws,'error','already_started');
      // initialize server-side timer
      room.started = true;
      room.startTs = Date.now();
      room.timeSec = Number(payload.timeSec) || room.timeSec || 10;
      room.endTs = room.startTs + (room.timeSec * 1000);
      // reset scores
      for (const p of Object.values(room.players)) p.score = 0;
      // broadcast start with server timestamp
      broadcastRoom(room, 'matchStarted', { startTs: room.startTs, endTs: room.endTs, timeSec: room.timeSec, players: getPlayersPublic(room) });
      // set server-side interval to finish match if nobody stops it
      room.finishTimeout = setTimeout(() => {
        finishMatch(roomId);
      }, (room.timeSec * 1000) + 250);
    }

    // SCORE UPDATE (client increments — server authoritatively accepts and broadcasts)
    if (type === 'scoreUpdate'){
      const {roomId, clientId, delta} = payload;
      if (!rooms.has(roomId)) return;
      const room = rooms.get(roomId);
      if (!room.started) return;
      const player = room.players[clientId];
      if (!player) return;
      // simple acceptance: increment server-side
      player.score = (player.score || 0) + Number(delta || 1);
      // broadcast updated scores
      broadcastRoom(room, 'scores', { players: getPlayersPublic(room) });
    }

    // END MATCH (anyone can request; server authoritative)
    if (type === 'endMatch'){
      const {roomId} = payload;
      if (rooms.has(roomId)) finishMatch(roomId);
    }

    // LEAVE ROOM
    if (type === 'leaveRoom'){
      const {roomId} = payload;
      if (rooms.has(roomId)) {
        const room = rooms.get(roomId);
        delete room.players[ws.id];
        broadcastRoom(room, 'playerLeft', { players: getPlayersPublic(room) });
        ws.roomId = null;
        // if empty, delete room and clear timeout
        if (Object.keys(room.players).length === 0) {
          if (room.finishTimeout) clearTimeout(room.finishTimeout);
          rooms.delete(roomId);
        } else {
          // if host left, pick new host
          if (room.hostId === ws.id) {
            room.hostId = Object.keys(room.players)[0];
            broadcastRoom(room,'hostChanged',{ hostId: room.hostId });
          }
        }
      }
    }
  });

  ws.on('close', () => {
    const rid = ws.roomId;
    if (rid && rooms.has(rid)) {
      const room = rooms.get(rid);
      delete room.players[ws.id];
      broadcastRoom(room, 'playerLeft', { players: getPlayersPublic(room) });
      if (Object.keys(room.players).length === 0) {
        if (room.finishTimeout) clearTimeout(room.finishTimeout);
        rooms.delete(rid);
      } else if (room.hostId === ws.id) {
        room.hostId = Object.keys(room.players)[0];
        broadcastRoom(room,'hostChanged',{ hostId: room.hostId });
      }
    }
  });
});

// helper: public player list (name + score + id)
function getPlayersPublic(room){
  const res = [];
  for (const [id,p] of Object.entries(room.players)){
    res.push({ id, name: p.name, score: p.score || 0 });
  }
  return res;
}

// finish match server-side, compute winner(s), persist bests
function finishMatch(roomId){
  const room = rooms.get(roomId);
  if (!room) return;
  if (room.finishTimeout) { clearTimeout(room.finishTimeout); room.finishTimeout = null; }
  room.started = false;
  // prepare results and update global leaderboard
  const players = getPlayersPublic(room);
  // sort by score desc
  players.sort((a,b)=>b.score - a.score);
  // persist each player's best to leaderboard
  const lb = readLeaderboard();
  for (const p of players){
    // find existing
    const idx = lb.findIndex(x => x.name === p.name);
    if (idx === -1) lb.push({ name: p.name, score: p.score, ts: Date.now() });
    else if (p.score > lb[idx].score) { lb[idx].score = p.score; lb[idx].ts = Date.now(); }
  }
  writeLeaderboard(lb);
  // notify room about match end with final scores
  broadcastRoom(room, 'matchEnded', { players, leaderboardTop: readLeaderboard().sort((a,b)=>b.score-a.score).slice(0,20) });

  // optionally delete the room after short delay so players can see final screen
  setTimeout(()=>{
    try {
      if (rooms.has(roomId)) rooms.delete(roomId);
    } catch(e){}
  }, 5000);
}

const PORT = process.env.PORT || 3000;
server.listen(PORT, ()=> console.log('Server listening on', PORT));
