const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
app.get("/", (_req, res) => res.status(200).json({
  ok: true, game: "GUNSHOT", service: "multiplayer-server",
  players: io.engine.clientsCount, uptime: Math.round(process.uptime())
}));
app.get("/health", (_req, res) => res.json({ ok: true, players: io.engine.clientsCount }));

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] },
  pingInterval: 25000,
  pingTimeout: 20000,
  maxHttpBufferSize: 1e6
});

const PORT = process.env.PORT || 3000;
const MATCH_MS = 5 * 60 * 1000;
const rooms = new Map();
const playerRoom = new Map();
const queueByKey = new Map();
let nextMatchId = 1;

function cleanText(v, max = 24) {
  return String(v ?? "").replace(/[<>]/g, "").trim().slice(0, max) || "Operative";
}
function roomKey(map, mode) { return `${map || "og"}:${mode || "ffa"}`; }
function roomFor(key) {
  if (!rooms.has(key)) rooms.set(key, {
    key, players: new Map(), started: false, endsAt: 0, map: "og", mode: "ffa",
    pickups: null, vehicles: new Map(), wave: 0, wipeSpots: []
  });
  return rooms.get(key);
}
function publicPlayer(s) {
  const p = s.data.player || {};
  return {
    id: s.id, name: p.name || "Operative", color: p.color ?? 0x00ffcc,
    visor: p.visor, helmet: p.helmet, armor: p.armor, emblem: p.emblem,
    x: p.x || 0, y: p.y || 2.2, z: p.z || 0, yaw: p.yaw || 0,
    hp: p.hp ?? 100, health: p.hp ?? 100, kills: p.kills || 0, deaths: p.deaths || 0
  };
}
function emitWaiting(room) {
  const mode = room.players.values().next().value?.data.mode || "ffa";
  const needed = mode === "1v1" ? 2 : mode === "2v2" ? 4 : 1;
  for (const s of room.players.values()) s.emit("matchWaiting", {
    mode, players: room.players.size, needed
  });
}
function startMatch(room) {
  if (room.started) return;
  room.started = true;
  room.endsAt = Date.now() + MATCH_MS;
  for (const s of room.players.values()) s.emit("matchStart", { msRemaining: MATCH_MS });
  clearTimeout(room.matchTimer);
  room.matchTimer = setTimeout(() => endMatch(room), MATCH_MS);
}
function endMatch(room) {
  if (!room.started) return;
  room.started = false;
  clearTimeout(room.matchTimer);
  const scores = [...room.players.values()].map(s => ({
    id: s.id, name: s.data.player?.name || "Operative",
    kills: s.data.player?.kills || 0, deaths: s.data.player?.deaths || 0
  })).sort((a,b) => b.kills - a.kills);
  io.to(room.key).emit("matchEnd", { scores });
}
function addToRoom(socket, map, mode) {
  let key;
  if (mode === "ffa" || mode === "coop") {
    key = roomKey(map, mode);
  } else {
    const needed = mode === "1v1" ? 2 : 4;
    const prefix = `${map}:${mode}:`;
    let waiting = [...rooms.values()].find(r => r.key.startsWith(prefix) && !r.started && r.players.size < needed);
    key = waiting ? waiting.key : `${prefix}${nextMatchId++}`;
  }
  const room = roomFor(key);
  room.map = map; room.mode = mode;
  socket.join(key);
  socket.data.roomKey = key;
  socket.data.map = map;
  socket.data.mode = mode;
  room.players.set(socket.id, socket);
  playerRoom.set(socket.id, key);
  socket.emit("currentPlayers", Object.fromEntries(
    [...room.players.entries()].filter(([id]) => id !== socket.id)
      .map(([id, s]) => [id, publicPlayer(s)])
  ));
  socket.to(key).emit("newPlayer", publicPlayer(socket));
  if (mode === "ffa" || mode === "coop") startMatch(room);
  else {
    const needed = mode === "1v1" ? 2 : 4;
    if (room.players.size >= needed) startMatch(room);
    else emitWaiting(room);
  }
  if (room.pickups) socket.emit("pickupState", room.pickups);
  socket.emit("requestPickupSpots");
  if (mode === "coop") {
    const host = [...room.players.keys()][0] === socket.id;
    socket.emit("wipeRole", { host });
  }
}
function leaveRoom(socket) {
  const key = playerRoom.get(socket.id);
  if (!key) return;
  const room = rooms.get(key);
  if (room) {
    room.players.delete(socket.id);
    room.vehicles.forEach(v => { if (v.riderId === socket.id) v.riderId = null; });
    socket.to(key).emit("playerDisconnected", socket.id);
    socket.to(key).emit("vehicleStates", [...room.vehicles.values()]);
    if (!room.players.size) {
      clearTimeout(room.matchTimer);
      rooms.delete(key);
    } else {
      if (room.started && room.mode !== "ffa" && room.mode !== "coop" && room.players.size < (room.mode === "1v1" ? 2 : 4)) {
        room.started = false; clearTimeout(room.matchTimer);
      }
      if (socket.data.mode !== "ffa" && socket.data.mode !== "coop") emitWaiting(room);
    }
  }
  playerRoom.delete(socket.id);
}
io.on("connection", socket => {
  const q = socket.handshake.query || {};
  const map = cleanText(q.map || "og", 24);
  const mode = ["ffa", "1v1", "2v2", "coop"].includes(q.mode) ? q.mode : "ffa";
  socket.data.player = { name: "Operative", hp: 100, kills: 0, deaths: 0 };
  addToRoom(socket, map, mode);

  socket.on("setIdentity", data => {
    const p = socket.data.player;
    if (!data || typeof data !== "object") return;
    p.name = cleanText(data.name);
    p.color = Number.isFinite(Number(data.color)) ? Number(data.color) : 0x00ffcc;
    p.visor = data.visor; p.helmet = data.helmet; p.armor = data.armor;
    p.emblem = typeof data.emblem === "string" ? data.emblem.slice(0, 120000) : null;
    const room = rooms.get(socket.data.roomKey);
    if (room) io.to(room.key).emit("playerIdentity", { id: socket.id, ...p });
  });

  socket.on("playerMovement", data => {
    if (!data || ![data.x,data.y,data.z,data.yaw].every(v => Number.isFinite(Number(v)))) return;
    const p = socket.data.player;
    p.x = Number(data.x); p.y = Number(data.y); p.z = Number(data.z); p.yaw = Number(data.yaw);
    p.stance = ["stand","crouch","prone"].includes(data.stance) ? data.stance : "stand";
    p.aiming = !!data.aiming; p.airborne = !!data.airborne;
    const room = rooms.get(socket.data.roomKey);
    if (room) socket.to(room.key).volatile.emit("playerMoved", { id: socket.id, ...p });
  });

  socket.on("hitPlayer", data => {
    if (!data || typeof data.targetId !== "string") return;
    const room = rooms.get(socket.data.roomKey);
    const target = room?.players.get(data.targetId);
    const damage = Math.max(0, Math.min(100, Number(data.damage) || 0));
    if (!target || target.id === socket.id || damage <= 0) return;
    const tp = target.data.player;
    if ((tp.hp ?? 100) <= 0) return;
    tp.hp = Math.max(0, (tp.hp ?? 100) - damage);
    target.emit("playerHit", { damage, attackerId: socket.id, weapon: cleanText(data.weapon, 32) });
    io.to(room.key).emit("playerHealth", { id: target.id, hp: tp.hp, health: tp.hp });
  });

  socket.on("playerDied", data => {
    const room = rooms.get(socket.data.roomKey);
    if (!room) return;
    const p = socket.data.player;
    p.hp = 0; p.deaths = (p.deaths || 0) + 1;
    const killer = room.players.get(data?.killerId);
    if (killer && killer.id !== socket.id) killer.data.player.kills = (killer.data.player.kills || 0) + 1;
    io.to(room.key).emit("playerDown", {
      victimId: socket.id, victimName: p.name,
      killerId: killer?.id || null, killerName: killer?.data.player?.name || "Environment",
      weapon: cleanText(data?.weapon || "Unknown", 32)
    });
  });

  socket.on("restartMatch", () => {
    const room = rooms.get(socket.data.roomKey);
    if (!room) return;
    for (const s of room.players.values()) {
      s.data.player.kills = 0; s.data.player.deaths = 0; s.data.player.hp = 100;
      s.emit("playerRespawn", { id: s.id, hp: 100 });
    }
    startMatch(room);
  });

  socket.on("chat", data => {
    const room = rooms.get(socket.data.roomKey);
    const text = String(data?.text || "").trim().slice(0, 140);
    if (room && text) io.to(room.key).emit("chat", {
      id: socket.id, name: socket.data.player.name, text
    });
  });

  socket.on("pickupSpots", data => {
    const room = rooms.get(socket.data.roomKey);
    if (!room || !Array.isArray(data)) return;
    room.pickups = data.slice(0, 300);
    socket.to(room.key).emit("pickupState", room.pickups);
  });
  socket.on("pickupTaken", data => {
    const room = rooms.get(socket.data.roomKey);
    if (!room || !data) return;
    io.to(room.key).emit("pickupTaken", data);
    setTimeout(() => io.to(room.key).emit("pickupRespawn", data), 12000);
  });

  socket.on("mountVehicle", data => {
    const room = rooms.get(socket.data.roomKey);
    if (!room || !data?.id) return;
    let v = room.vehicles.get(data.id) || { id: data.id, x: 0, z: 0, riderId: null };
    if (v.riderId && v.riderId !== socket.id) return socket.emit("mountDenied", { id: data.id });
    v.riderId = socket.id; room.vehicles.set(data.id, v);
    io.to(room.key).emit("vehicleChanged", v);
  });
  socket.on("dismountVehicle", data => {
    const room = rooms.get(socket.data.roomKey);
    const v = room?.vehicles.get(data?.id);
    if (!v || v.riderId !== socket.id) return;
    v.riderId = null; v.x = Number(data.x) || 0; v.z = Number(data.z) || 0;
    io.to(room.key).emit("vehicleChanged", v);
  });

  // Wipeout/co-op events are deliberately room-scoped so separate matches never mix.
  socket.on("wipeSpots", spots => {
    const room = rooms.get(socket.data.roomKey);
    if (!room || socket.data.mode !== "coop" || !Array.isArray(spots)) return;
    room.wipeSpots = spots.slice(0, 40);
    socket.to(room.key).emit("wipeSpots", room.wipeSpots);
    if (!room.wipeStarted) {
      room.wipeStarted = true;
      room.wave = 1;
      io.to(room.key).emit("wipeWave", { wave: 1, boss: false });
      io.to(room.key).emit("wipeState", { wave: 1, phase: "fight", alive: 0, queue: 0, nextIn: 0 });
    }
  });
  socket.on("wipePos", list => {
    const room = rooms.get(socket.data.roomKey);
    if (room && Array.isArray(list)) socket.to(room.key).volatile.emit("wipePos", list.slice(0, 100));
  });
  socket.on("wipeHp", data => {
    const room = rooms.get(socket.data.roomKey);
    if (room && data && Number.isFinite(Number(data.hp))) socket.to(room.key).emit("wipeHp", data);
  });

  socket.on("disconnect", () => leaveRoom(socket));
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`GUNSHOT multiplayer server listening on ${PORT}`);
});
