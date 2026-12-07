"use strict";

// GUNSHOT + SEEK multiplayer server (one game, one server).
//   GUNSHOT: default namespace, separate rooms per map and game mode.
//   SEEK:    "/seek" namespace, 4-digit private rooms.

const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

// ---------- config ----------

const PORT = Number(process.env.PORT) || 3000;
const MAP_IDS = ["og", "mini", "house"];
const CUSTOM_ID_RE = /^custom-[a-f0-9]{8}$/;
const MAX_CUSTOM_MAP_OBJECTS = 3000;
const MAX_CUSTOM_MAP_BYTES = 750000;
const MAX_PLAYERS_PER_ROOM = 64;
const MAX_PICKUP_SPOTS = 300;
const MAX_GUNSHOT_ROOMS = 200;

const MATCH_MS = 5 * 60 * 1000;
const MATCH_BREAK_MS = 10 * 1000;
const MAX_HP = 100;
const RESPAWN_MS = 2500;
const PICKUP_RESPAWN_MS = 20 * 1000;

// Hit validation. Damage caps match the client's weapon table (client file, GUNSHOTV20).
// Headshots multiply damage by 2.5 on the client, so the cap includes that.
const HEADSHOT_MULT = 2.5;
// Fire-rate limits (ms between shots) from the client's weapon table.
// PELLETS = how many hits one shot may land. Multi-target weapons get 64 so an area blast isn't rejected.
const WEAPON_FIRE_MS = {
  Rifle: 120, Pistol: 300, Shotgun: 500, Sniper: 900, Chaingun: 70,
  Revolver: 650, SMG: 90, TANK: 1000, Grenade: 1000, Melee: 500
};
const WEAPON_PELLETS = { Shotgun: 5, TANK: 64, Grenade: 64, Melee: 64 };
const WEAPON_MAX_DAMAGE = {
  Rifle: 18,
  Pistol: 25,
  Shotgun: 14,
  Sniper: 85,
  Chaingun: 12,
  Revolver: 60,
  SMG: 5,
  TANK: 80,
  Grenade: 80,
  Melee: 40,
  Bot: 60
};

// Movement clamp. These are generous first-pass limits (units per second).
// Tune them by logging real movement from a normal play session.
const MAX_FOOT_SPEED = 150;
const MAX_VEHICLE_SPEED = 400;
const MAX_VERTICAL_SPEED = 200;
const MOVE_VIOLATIONS_BEFORE_RESYNC = 5;

// SEEK settings
const SEEK_BLIND_TIME = 20;
const SEEK_HUNT_TIME = 300;
const SEEK_CATCH_RANGE = 6.5;
const SEEK_MIN_PLAYERS = 2;
const SEEK_MAX_PLAYERS = 8;
const SEEK_CRATE_EVERY = 20;
const MAX_SEEK_ROOMS = 300;

// ---------- state ----------

const rooms = new Map();
const customMapRooms = new Map();
const seekRooms = new Map();      // code -> room
const seekSocketRoom = new Map(); // socket.id -> code
const SEEK_QUICK_SIZE = 5;            // quick match = 5 players
const SEEK_QUICK_COUNTDOWN_MS = 3000;
const seekQueues = { bedroom: [], kitchen: [] }; // map -> [{ id, name }]
const seekQueued = new Map();         // socket.id -> map

// ---------- app setup ----------

const app = express();
app.set("trust proxy", 1);

const server = http.createServer(app);

const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] },
  maxHttpBufferSize: 1e6,
  pingTimeout: 30000,
  pingInterval: 25000
});

// ---------- rate limiting ----------

// Token bucket per socket and per action. `rate` tokens are added per second, up to `burst`.
// Returns false when the action should be dropped.
function takeTokens(socket, key, rate, burst, cost = 1) {
  const now = Date.now();
  if (!socket.data.buckets) socket.data.buckets = {};
  const b = socket.data.buckets[key] || { t: now, n: burst };
  b.n = Math.min(burst, b.n + ((now - b.t) / 1000) * rate);
  b.t = now;
  socket.data.buckets[key] = b;
  if (b.n < cost) return false;
  b.n -= cost;
  return true;
}

// ---------- LiteShot helpers ----------

function obj(value) {
  return value && typeof value === "object" ? value : {};
}

function num(value, fallback = 0) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function cleanMode(value) {
  return value === "1v1" || value === "2v2" || value === "coop" ? value : "ffa";
}

function roomKeyFor(mapName, mode) {
  return `${mapName}::${mode}`;
}

function cleanMap(value) {
  if (typeof value === "string") {
    if (MAP_IDS.includes(value)) return value;
    if (CUSTOM_ID_RE.test(value)) return value;
  }
  return "og";
}

function isCustom(mapName) {
  return mapName.startsWith("custom-");
}

function cleanName(value) {
  if (typeof value !== "string") return "Player";
  return value.replace(/[<>]/g, "").trim().slice(0, 20) || "Player";
}

function cleanColor(value) {
  const color = Number(value);
  return Number.isFinite(color) ? color >>> 0 : 0x00ffcc;
}

function getRoom(mapName, mode = "ffa") {
  let room = rooms.get(mapName);

  if (!room) {
    room = {
      players: new Map(),
      mode,
      capacity: mode === "1v1" ? 2 : mode === "2v2" ? 4 : MAX_PLAYERS_PER_ROOM,
      vehicles: new Map(),
      pickups: null,
      takenPickups: new Map(),
      match: null
    };

    rooms.set(mapName, room);
  }

  return room;
}

function newPlayer(id, mapName, team = 0) {
  return {
    id,
    map: mapName,
    team,
    name: "Player",
    color: 0x00ffcc,
    visor: null,
    helmet: null,
    armor: null,
    emblem: null,
    x: 0,
    y: 0,
    z: 0,
    yaw: 0,
    movedAt: 0,
    stance: "stand",
    aiming: false,
    airborne: false,
    moveViolations: 0,
    hp: MAX_HP,
    kills: 0,
    deaths: 0,
    alive: true,
    announced: false,
    respawnTimer: null,
    vehicleId: null
  };
}

function publicPlayer(p) {
  return {
    id: p.id,
    name: p.name,
    color: p.color,
    visor: p.visor,
    helmet: p.helmet,
    armor: p.armor,
    emblem: p.emblem,
    map: p.map,
    team: p.team,
    x: p.x,
    y: p.y,
    z: p.z,
    yaw: p.yaw,
    hp: p.hp,
    kills: p.kills,
    deaths: p.deaths,
    alive: p.alive,
    stance: p.stance,
    aiming: p.aiming,
    airborne: p.airborne
  };
}

function ctxOf(socket) {
  const mapName = socket.data.mapName;
  const room = rooms.get(mapName);
  const me = room && room.players.get(socket.id);

  return room && me ? { mapName, room, me } : null;
}

function safe(name, fn) {
  return (...args) => {
    try {
      fn(...args);
    } catch (err) {
      console.error(`Handler "${name}" failed:`, err);
    }
  };
}

function pickupKey(kind, id) {
  return `${String(kind)}|${String(id)}`;
}

function releaseVehicleOf(mapName, room, socketId) {
  for (const v of room.vehicles.values()) {
    if (v.riderId === socketId) {
      v.riderId = null;
      io.to(mapName).emit("vehicleChanged", { ...v });
    }
  }
}

// ---------- LiteShot match ----------

function startMatch(mapName) {
  const room = rooms.get(mapName);

  if (!room || room.match) return;

  if (room.mode !== "ffa" && room.players.size < room.capacity) {
    io.to(mapName).emit("matchWaiting", {
      mode: room.mode,
      needed: room.capacity,
      players: room.players.size
    });

    return;
  }

  room.match = {
    endsAt: Date.now() + MATCH_MS,
    timer: setTimeout(() => endMatch(mapName), MATCH_MS),
    breakTimer: null
  };

  io.to(mapName).emit("matchStart", {
    msRemaining: MATCH_MS,
    mode: room.mode,
    players: room.players.size,
    capacity: room.capacity
  });
}

function endMatch(mapName) {
  const room = rooms.get(mapName);

  if (!room || !room.match) return;

  clearTimeout(room.match.timer);
  room.match = null;

  const scores = [...room.players.values()]
    .map((p) => ({
      id: p.id,
      name: p.name,
      kills: p.kills,
      deaths: p.deaths
    }))
    .sort((a, b) => b.kills - a.kills);

  const teamScores =
    room.mode === "2v2" || room.mode === "1v1"
      ? [1, 2].map(team => ({
          team,
          kills: [...room.players.values()]
            .filter(p => p.team === team)
            .reduce((sum, p) => sum + p.kills, 0)
        }))
      : [];

  io.to(mapName).emit("matchEnd", {
    scores,
    mode: room.mode,
    teamScores
  });

  for (const p of room.players.values()) {
    p.kills = 0;
    p.deaths = 0;
    p.hp = MAX_HP;
    p.alive = true;
  }

  const breakTimer = setTimeout(() => {
    const current = rooms.get(mapName);

    if (current && current.players.size > 0 && !current.match) {
      startMatch(mapName);
    }
  }, MATCH_BREAK_MS);

  room.breakTimer = breakTimer;
}

// ---------- WIPEOUT co-op (server-run waves) ----------
// Not wired into the current client (no wipe* listeners in GUNSHOTV20.html).
// Kept for later; it only runs for mode "coop".

const WIPE_FIRST_BREAK_MS = 4000;
const WIPE_NEXT_BREAK_MS = 10000;
const WIPE_OVERRUN_BREAK_MS = 5000;
const WIPE_SPAWN_GAP_MS = 900;

function wipeStart(mapName, room) {
  room.wipe = {
    phase: "break", wave: 0, queue: 0, lastSpawn: 0,
    nextAt: Date.now() + WIPE_FIRST_BREAK_MS,
    host: null, spots: [], bots: new Map(), seq: 0,
    timer: setInterval(() => wipeTick(mapName), 250),
    stateTimer: setInterval(() => wipeBroadcast(mapName), 500)
  };
}

function wipeStop(room) {
  if (!room.wipe) return;
  clearInterval(room.wipe.timer);
  clearInterval(room.wipe.stateTimer);
  room.wipe = null;
}

// Host = the client that runs bot AI and reports bot positions.
function wipeAssignHost(mapName, room) {
  const w = room.wipe;
  if (!w) return;
  if (!w.host || !room.players.has(w.host)) {
    w.host = room.players.size ? [...room.players.keys()][0] : null;
  }
  for (const id of room.players.keys()) {
    io.to(id).emit("wipeRole", { host: id === w.host });
  }
}

function wipeSpawnOne(mapName, room, boss) {
  const w = room.wipe;
  const spot = w.spots[Math.floor(Math.random() * w.spots.length)];
  const shooter = boss ? true : Math.random() < Math.min(0.7, 0.2 + w.wave * 0.08);
  const hp = boss ? 900 + w.wave * 80 : 100 + w.wave * 10;
  const id = "b" + (++w.seq);
  w.bots.set(id, { id, hp, boss, shooter });
  if (!boss) w.queue--;
  io.to(mapName).emit("wipeSpawn", {
    id, x: spot.x, y: spot.y || 0, z: spot.z, shooter, boss, hp, wave: w.wave
  });
}

function wipeTick(mapName) {
  const room = rooms.get(mapName);
  if (!room || !room.wipe) return;
  const w = room.wipe;
  const now = Date.now();

  if (w.phase === "break") {
    if (now >= w.nextAt && w.spots.length > 0) {
      w.wave++;
      w.phase = "fight";
      w.queue = Math.min(24, 3 + w.wave * 2);
      w.lastSpawn = 0;
      const boss = w.wave % 5 === 0;
      io.to(mapName).emit("wipeWave", { wave: w.wave, boss });
      if (boss) wipeSpawnOne(mapName, room, true);
    }
    return;
  }

  if (w.queue > 0 && now - w.lastSpawn >= WIPE_SPAWN_GAP_MS) {
    w.lastSpawn = now;
    wipeSpawnOne(mapName, room, false);
  }

  if (w.queue === 0 && w.bots.size === 0) {
    w.phase = "break";
    w.nextAt = now + WIPE_NEXT_BREAK_MS;
    io.to(mapName).emit("wipeCleared", { wave: w.wave });
  }
}

function wipeBroadcast(mapName) {
  const room = rooms.get(mapName);
  if (!room || !room.wipe) return;
  const w = room.wipe;
  io.to(mapName).emit("wipeState", {
    phase: w.phase,
    wave: w.wave,
    queue: w.queue,
    alive: w.bots.size,
    nextIn: Math.max(0, w.nextAt - Date.now())
  });
}

function wipeOverrun(mapName, room) {
  const w = room.wipe;
  if (!w) return;
  w.bots.clear();
  w.queue = 0;
  w.wave = 0;
  w.phase = "break";
  w.nextAt = Date.now() + WIPE_OVERRUN_BREAK_MS;
  io.to(mapName).emit("wipeClear");
  io.to(mapName).emit("wipeOverrun");
}

function stopRoomTimers(room) {
  wipeStop(room);
  if (room.match) {
    clearTimeout(room.match.timer);
    room.match = null;
  }

  if (room.breakTimer) {
    clearTimeout(room.breakTimer);
    room.breakTimer = null;
  }
}

// ---------- LiteShot combat ----------

function killPlayer(mapName, room, victim, killer, weapon) {
  victim.alive = false;
  victim.hp = 0;
  victim.deaths += 1;
  killer.kills += 1;

  releaseVehicleOf(mapName, room, victim.id);

  io.to(mapName).emit("playerDown", {
    victimId: victim.id,
    killerId: killer.id,
    victimName: victim.name,
    killerName: killer.name,
    weapon
  });

  if (room.mode === "coop") wipeOverrun(mapName, room);

  clearTimeout(victim.respawnTimer);

  victim.respawnTimer = setTimeout(() => {
    victim.alive = true;
    victim.hp = MAX_HP;
    victim.movedAt = 0;          // allow the client's new spawn position without a jump check
    victim.moveViolations = 0;
    victim.respawnTimer = null;
  }, RESPAWN_MS);
}

// ---------- LiteShot custom maps ----------

function safeLevel(level) {
  if (
    !level ||
    typeof level !== "object" ||
    !Array.isArray(level.objects) ||
    level.objects.length > MAX_CUSTOM_MAP_OBJECTS
  ) {
    return null;
  }

  const objects = [];

  for (const o of level.objects) {
    if (!o || typeof o !== "object") continue;

    const vehicle =
      o.vehicle == null
        ? null
        : Math.max(0, Math.min(2, num(o.vehicle)));

    objects.push({
      x: num(o.x),
      z: num(o.z),
      type: Math.max(0, Math.min(5, num(o.type))),
      color: cleanColor(o.color ?? 0x4488ff),
      vehicle,
      rotation: num(o.rotation)
    });
  }

  const result = {
    name: String(level.name || "Custom Level").slice(0, 80),
    arenaSize: Math.max(60, Math.min(1200, num(level.arenaSize, 300))),
    objects
  };

  const bytes = Buffer.byteLength(JSON.stringify(result), "utf8");

  return bytes <= MAX_CUSTOM_MAP_BYTES ? result : null;
}

// ---------- SEEK helpers ----------

function seekMakeCode() {
  if (seekRooms.size >= MAX_SEEK_ROOMS) return null;
  for (let i = 0; i < 200; i++) {
    const c = String(1000 + Math.floor(Math.random() * 9000));
    if (!seekRooms.has(c)) return c;
  }
  return null;
}

function seekName(v) {
  return (typeof v === "string" ? v.replace(/[<>]/g, "").trim().slice(0, 12) : "") || "PLAYER";
}

function seekNum(v, lo, hi, d) {
  const n = Number(v);
  return Number.isFinite(n) ? Math.max(lo, Math.min(hi, n)) : d;
}

function seekLobby(room) {
  return {
    code: room.code,
    host: room.host,
    max: room.max,
    count: room.players.size,
    players: [...room.players.values()].map(p => ({ id: p.id, name: p.name }))
  };
}

function seekResetToLobby(room) {
  clearInterval(room.tickTimer);
  clearInterval(room.crateTimer);
  room.tickTimer = null;
  room.crateTimer = null;
  room.phase = "lobby";
  room.claimed = null;
  for (const p of room.players.values()) {
    p.role = "hider";
    p.found = false;
  }
}

function seekEndRound(nsp, room, winner) {
  if (room.phase === "lobby") return;
  nsp.to(room.code).emit("roundEnd", { winner });
  seekResetToLobby(room);
  nsp.to(room.code).emit("lobby", seekLobby(room));
}

function seekAliveHiders(room) {
  return [...room.players.values()].filter(p => p.role === "hider" && !p.found).length;
}

function seekStartRound(nsp, room) {
  const ids = [...room.players.keys()];
  const seekerId = ids[Math.floor(Math.random() * ids.length)];

  for (const p of room.players.values()) {
    p.role = p.id === seekerId ? "seeker" : "hider";
    p.found = false;
  }

  room.phase = "blind";
  room.blindT = SEEK_BLIND_TIME;
  room.timeLeft = SEEK_HUNT_TIME;
  room.claimed = new Set();

  nsp.to(room.code).emit("roundStart", {
    blindT: room.blindT,
    timeLeft: room.timeLeft,
    players: [...room.players.values()].map(p => ({ id: p.id, name: p.name, role: p.role }))
  });

  clearInterval(room.tickTimer);
  room.tickTimer = setInterval(() => {
    if (room.phase === "blind") {
      room.blindT -= 1;
      if (room.blindT <= 0) {
        room.phase = "hunt";
        nsp.to(room.code).emit("phase", { phase: "hunt" });
      }
    } else if (room.phase === "hunt") {
      room.timeLeft -= 1;
      if (room.timeLeft <= 0) {
        seekEndRound(nsp, room, "hiders");
        return;
      }
    }

    if (room.phase !== "lobby") {
      nsp.to(room.code).emit("tick", { phase: room.phase, blindT: room.blindT, timeLeft: room.timeLeft });
    }
  }, 1000);

  clearInterval(room.crateTimer);
  room.crateTimer = setInterval(() => {
    if (room.phase !== "hunt") return;
    const hostSock = nsp.sockets.get(room.host);
    if (hostSock) hostSock.emit("dropCrate");
  }, SEEK_CRATE_EVERY * 1000);
}

function seekStopRoom(room) {
  clearInterval(room.tickTimer);
  clearInterval(room.crateTimer);
  room.tickTimer = null;
  room.crateTimer = null;
}

// ---------- HTTP ----------

app.get("/", (req, res) => {
  res.status(200).send("GUNSHOT + SEEK multiplayer server is running.");
});

app.get("/health", (req, res) => {
  res.json({
    status: "ok",
    games: ["GUNSHOT", "SEEK"],
    onlineModes: ["ffa", "1v1", "2v2"],
    players: io.engine.clientsCount,
    rooms: rooms.size,
    seekRooms: seekRooms.size,
    hostedCustomMaps: customMapRooms.size
  });
});

// Live GUNSHOT room state, including which online modes are currently active.
app.get("/status", (req, res) => {
  const activeRooms = [...rooms.entries()].map(([key, room]) => ({
    room: key,
    map: key.split("::")[0],
    mode: room.mode,
    players: room.players.size,
    capacity: room.capacity,
    state: room.match ? "ongoing" : (room.mode === "ffa" || room.players.size >= room.capacity ? "ready" : "waiting"),
    msRemaining: room.match ? Math.max(0, room.match.endsAt - Date.now()) : 0
  }));
  res.json({ status: "ok", activeRooms });
});

// ---------- LiteShot sockets (default namespace) ----------

io.on("connection", (socket) => {
  const baseMapName = cleanMap(socket.handshake.query?.map);
  const mode = cleanMode(socket.handshake.query?.mode);
  const mapName = roomKeyFor(baseMapName, mode);

  const existing = rooms.get(mapName);

  const capacity =
    mode === "1v1" ? 2 :
    mode === "2v2" ? 4 :
    MAX_PLAYERS_PER_ROOM;

  if (existing && existing.players.size >= capacity) {
    socket.emit("serverFull", {
      map: baseMapName,
      mode
    });

    socket.disconnect(true);
    return;
  }

  if (!existing && rooms.size >= MAX_GUNSHOT_ROOMS) {
    socket.emit("serverFull", { map: baseMapName, mode });
    socket.disconnect(true);
    return;
  }

  const room = getRoom(mapName, mode);
  if (mode === "coop" && !room.wipe) wipeStart(mapName, room);

  const team =
    mode === "1v1" || mode === "2v2"
      ? (
          [...room.players.values()].filter(p => p.team === 1).length <=
          [...room.players.values()].filter(p => p.team === 2).length
            ? 1
            : 2
        )
      : 0;

  socket.data.mapName = mapName;
  socket.data.baseMapName = baseMapName;
  socket.data.mode = mode;
  socket.data.playerName = "Player";

  socket.join(mapName);

  room.players.set(
    socket.id,
    newPlayer(socket.id, baseMapName, team)
  );
  if (room.wipe) wipeAssignHost(mapName, room);

  function sendCustomMap() {
    if (!isCustom(baseMapName)) return;

    const published = customMapRooms.get(baseMapName);

    if (published) {
      socket.emit("customMapData", {
        roomId: baseMapName,
        level: published.level
      });
    } else {
      socket.emit("customMapMissing", {
        roomId: baseMapName
      });
    }
  }

  sendCustomMap();

  socket.on("requestCustomMap", safe("requestCustomMap", (data) => {
    if (!takeTokens(socket, "customReq", 0.5, 2)) return;
    const roomId = obj(data).roomId || baseMapName;

    if (roomId !== baseMapName || !isCustom(roomId)) return;

    sendCustomMap();
  }));

  socket.on("hostCustomMap", safe("hostCustomMap", (data) => {
    if (!takeTokens(socket, "customHost", 0.2, 1)) return;
    const d = obj(data);

    if (!isCustom(baseMapName) || d.roomId !== baseMapName) return;

    const level = safeLevel(d.level);

    if (!level) {
      socket.emit("customMapHostError", {
        reason: "Invalid map or map exceeds the size limit."
      });

      return;
    }

    const current = customMapRooms.get(baseMapName);

    if (current && current.hostSocketId !== socket.id) {
      socket.emit("customMapHostError", {
        reason: "Another player is hosting this map."
      });

      return;
    }

    customMapRooms.set(baseMapName, {
      hostSocketId: socket.id,
      level,
      publishedAt: Date.now()
    });

    socket.emit("customMapHostAck", {
      roomId: baseMapName
    });

    socket.to(mapName).emit("customMapData", {
      roomId: baseMapName,
      level
    });
  }));

  socket.on("setIdentity", safe("setIdentity", (data) => {
    if (!takeTokens(socket, "identity", 1, 5)) return;
    const ctx = ctxOf(socket);

    if (!ctx) return;

    const { room: r, me } = ctx;
    const d = obj(data);

    Object.assign(me, {
      name: cleanName(d.name),
      color: cleanColor(d.color),
      visor: d.visor ?? null,
      helmet: d.helmet ?? null,
      armor: d.armor ?? null,
      emblem: d.emblem ?? null
    });

    socket.data.playerName = me.name;

    if (!me.announced) {
      me.announced = true;

      const others = {};

      for (const [id, p] of r.players) {
        if (id !== socket.id) {
          others[id] = publicPlayer(p);
        }
      }

      socket.emit("currentPlayers", others);

      socket.to(mapName).emit("newPlayer", publicPlayer(me));

      socket.emit("vehicleStates", [...r.vehicles.values()]);

      if (r.pickups) {
        socket.emit("pickupState", r.pickups);

        for (const t of r.takenPickups.values()) {
          socket.emit("pickupTaken", {
            kind: t.kind,
            id: t.id
          });
        }
      } else {
        socket.emit("requestPickupSpots");
      }

      if (r.match) {
        socket.emit("matchStart", {
          msRemaining: Math.max(0, r.match.endsAt - Date.now()),
          mode: r.mode,
          players: r.players.size,
          capacity: r.capacity
        });
      } else {
        if (r.mode === "ffa" || r.players.size >= r.capacity) {
          startMatch(mapName);
        } else {
          io.to(mapName).emit("matchWaiting", {
            mode: r.mode,
            needed: r.capacity,
            players: r.players.size
          });
        }
      }
    } else {
      io.to(mapName).emit("playerIdentity", publicPlayer(me));
    }
  }));

  socket.on("playerMovement", safe("playerMovement", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx) return;
    if (!takeTokens(socket, "move", 40, 80)) return;

    const d = obj(data);
    const { me } = ctx;

    const x = num(d.x);
    const y = num(d.y);
    const z = num(d.z);
    const now = Date.now();

    // Movement clamp: reject jumps faster than a player could travel.
    // After several rejections in a row, accept the new position (covers respawns and lag spikes).
    if (me.movedAt) {
      const dt = Math.min(2, (now - me.movedAt) / 1000) + 0.25;
      const maxFlat = (me.vehicleId ? MAX_VEHICLE_SPEED : MAX_FOOT_SPEED) * dt;
      const maxVert = MAX_VERTICAL_SPEED * dt;
      const tooFast =
        Math.hypot(x - me.x, z - me.z) > maxFlat ||
        Math.abs(y - me.y) > maxVert;

      if (tooFast && me.moveViolations < MOVE_VIOLATIONS_BEFORE_RESYNC) {
        me.moveViolations += 1;
        return;
      }
      me.moveViolations = tooFast ? me.moveViolations : 0;
    }

    me.x = x;
    me.y = y;
    me.z = z;
    me.yaw = num(d.yaw);
    me.movedAt = now;
    me.stance = ["stand", "crouch", "prone"].includes(d.stance) ? d.stance : "stand";
    me.aiming = !!d.aiming;
    me.airborne = !!d.airborne;

    socket.to(mapName).emit("playerMoved", {
      id: me.id,
      x: me.x,
      y: me.y,
      z: me.z,
      yaw: me.yaw,
      stance: me.stance,
      aiming: me.aiming,
      airborne: me.airborne
    });
  }));

  socket.on("hitPlayer", safe("hitPlayer", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx) return;
    if (!takeTokens(socket, "hit", 25, 40)) return;

    const d = obj(data);
    const { room: r, me } = ctx;

    const target = r.players.get(String(d.targetId));

    // Co-op: the wave host's bots may damage any player, the host included.
    const isBotHit = String(d.weapon) === "Bot" && r.mode === "coop" && !!r.wipe && r.wipe.host === socket.id;
    if (!target || (target.id === me.id && !isBotHit) || !target.alive || !me.alive) {
      return;
    }
    if (isBotHit && !takeTokens(socket, "botHit", 30, 60)) return;

    // Prevent friendly fire in team modes.
    if (r.mode !== "ffa" && r.mode !== "coop" && target.team === me.team) {
      return;
    }

    // Weapon must be a known name, and damage must fit that weapon (headshots included).
    const weapon = String(d.weapon || "Unknown").slice(0, 20);
    const cap = WEAPON_MAX_DAMAGE[weapon];

    if (cap === undefined) return;

    const damage = Math.max(0, num(d.damage));

    if (damage <= 0 || damage > Math.ceil(cap * HEADSHOT_MULT)) return;

    // Fire-rate check: a new shot must wait out the weapon's cooldown; hits per shot are capped by pellets.
    if (!isBotHit) {
    const now = Date.now();
    const fireMs = WEAPON_FIRE_MS[weapon];
    const pellets = WEAPON_PELLETS[weapon] || 1;
    let shot = me.shot;
    if (!shot || shot.weapon !== weapon || now - shot.at >= fireMs * 0.8) {
      shot = { weapon, at: now, hits: 0 };
      me.shot = shot;
    }
    if (shot.hits >= pellets) return;
    shot.hits += 1;
    }

    target.hp = Math.max(0, target.hp - damage);

    io.to(target.id).emit("playerHit", {
      damage,
      attackerId: me.id,
      weapon
    });

    if (target.hp <= 0) {
      killPlayer(mapName, r, target, me, weapon);
    }
  }));

  socket.on("playerDied", () => {});

  socket.on("restartMatch", safe("restartMatch", () => {
    if (!ctxOf(socket)) return;
    if (!takeTokens(socket, "restart", 0.2, 1)) return;

    startMatch(mapName);
  }));

  socket.on("chat", safe("chat", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx) return;
    if (!takeTokens(socket, "chat", 0.7, 3)) return;

    const raw =
      typeof data === "string"
        ? data
        : obj(data).text ?? obj(data).message;

    if (typeof raw !== "string") return;

    const text = raw.replace(/[<>]/g, "").trim().slice(0, 140);

    if (!text) return;

    io.to(mapName).emit("chat", {
      id: socket.id,
      name: ctx.me.name,
      text,
      time: Date.now()
    });
  }));

  socket.on("pickupSpots", safe("pickupSpots", (spots) => {
    const ctx = ctxOf(socket);

    if (!ctx || ctx.room.pickups || !Array.isArray(spots)) return;

    ctx.room.pickups = spots
      .filter((s) => s && typeof s === "object")
      .slice(0, MAX_PICKUP_SPOTS);

    ctx.room.takenPickups.clear();

    io.to(mapName).emit("pickupState", ctx.room.pickups);
  }));

  socket.on("pickupTaken", safe("pickupTaken", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx || !ctx.room.pickups) return;
    if (!takeTokens(socket, "pickup", 5, 10)) return;

    const d = obj(data);

    if (d.kind == null || d.id == null) return;

    const exists = ctx.room.pickups.some(
      (p) => p.kind === d.kind && String(p.id) === String(d.id)
    );

    if (!exists) return;

    const key = pickupKey(d.kind, d.id);

    if (ctx.room.takenPickups.has(key)) return;

    const r = ctx.room;

    r.takenPickups.set(key, {
      kind: d.kind,
      id: d.id
    });

    socket.to(mapName).emit("pickupTaken", {
      kind: d.kind,
      id: d.id
    });

    setTimeout(() => {
      if (rooms.get(mapName) !== r) return;

      r.takenPickups.delete(key);

      io.to(mapName).emit("pickupRespawn", {
        kind: d.kind,
        id: d.id
      });
    }, PICKUP_RESPAWN_MS);
  }));

  socket.on("mountVehicle", safe("mountVehicle", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx) return;
    if (!takeTokens(socket, "mount", 2, 5)) return;

    const { room: r, me } = ctx;

    const rawId = obj(data).id;

    if (rawId == null) return;

    const key = String(rawId);

    let v = r.vehicles.get(key);

    if (!v) {
      v = {
        id: rawId,
        riderId: null,
        x: 0,
        z: 0
      };

      r.vehicles.set(key, v);
    }

    if (v.riderId && v.riderId !== socket.id) {
      socket.emit("mountDenied", {
        id: rawId
      });

      return;
    }

    releaseVehicleOf(mapName, r, socket.id);

    v.riderId = socket.id;
    me.vehicleId = key;

    io.to(mapName).emit("vehicleChanged", { ...v });
  }));

  socket.on("dismountVehicle", safe("dismountVehicle", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx) return;
    if (!takeTokens(socket, "mount", 2, 5)) return;

    const { room: r } = ctx;
    const d = obj(data);

    const v = r.vehicles.get(String(d.id));

    if (!v || v.riderId !== socket.id) return;

    v.riderId = null;
    v.x = num(d.x, v.x);
    v.z = num(d.z, v.z);

    ctx.me.vehicleId = null;

    io.to(mapName).emit("vehicleChanged", { ...v });
  }));

  // Co-op wave events (not used by the current client; see the WIPEOUT note above).
  socket.on("wipeSpots", safe("wipeSpots", (spots) => {
    const ctx = ctxOf(socket);
    if (!ctx || !ctx.room.wipe || ctx.room.wipe.host !== socket.id || !Array.isArray(spots)) return;
    ctx.room.wipe.spots = spots.slice(0, 60)
      .map(p => ({ x: num(p && p.x), z: num(p && p.z), y: num(p && p.y) }));
  }));

  socket.on("wipeHp", safe("wipeHp", (data) => {
    const ctx = ctxOf(socket);
    if (!ctx || !ctx.room.wipe) return;
    const d = obj(data);
    const w = ctx.room.wipe;
    const bot = w.bots.get(String(d.id));
    if (!bot) return;
    const hp = num(d.hp, bot.hp);
    if (hp >= bot.hp) return;
    bot.hp = hp;
    if (bot.hp <= 0) {
      w.bots.delete(bot.id);
      io.to(mapName).emit("wipeDown", { id: bot.id });
    }
  }));

  socket.on("wipePos", safe("wipePos", (arr) => {
    const ctx = ctxOf(socket);
    if (!ctx || !ctx.room.wipe || ctx.room.wipe.host !== socket.id || !Array.isArray(arr)) return;
    socket.volatile.to(mapName).emit("wipePos", arr.slice(0, 40).map(p => ({
      id: String(p && p.id), x: num(p && p.x), y: num(p && p.y), z: num(p && p.z), r: num(p && p.r)
    })));
  }));

  socket.on("disconnect", () => {
    try {
      const r = rooms.get(mapName);

      if (r) {
        const me = r.players.get(socket.id);

        if (me) {
          clearTimeout(me.respawnTimer);
        }

        releaseVehicleOf(mapName, r, socket.id);

        r.players.delete(socket.id);
        if (r.wipe) wipeAssignHost(mapName, r);

        socket.to(mapName).emit("playerDisconnected", socket.id);

        if (r.mode !== "ffa" && r.match && r.players.size < r.capacity) {
          stopRoomTimers(r);

          io.to(mapName).emit("matchWaiting", {
            mode: r.mode,
            needed: r.capacity,
            players: r.players.size
          });
        }

        if (r.players.size === 0) {
          stopRoomTimers(r);

          if (MAP_IDS.includes(mapName)) {
            r.pickups = null;
            r.takenPickups.clear();
            r.vehicles.clear();
          } else {
            rooms.delete(mapName);
          }
        }
      }

      if (isCustom(baseMapName)) {
        const published = customMapRooms.get(baseMapName);

        if (published && published.hostSocketId === socket.id) {
          customMapRooms.delete(baseMapName);

          socket.to(mapName).emit("customMapMissing", {
            roomId: baseMapName
          });
        }
      }

      console.log(
        "Player disconnected:",
        socket.id,
        "from",
        baseMapName,
        mode
      );
    } catch (err) {
      console.error("Disconnect cleanup failed:", err);
    }
  });
});

// ---------- SEEK sockets ("/seek" namespace) ----------

const seekNsp = io.of("/seek");

seekNsp.on("connection", (socket) => {
  socket.on("create", (data, ack) => {
    if (!takeTokens(socket, "seekRoom", 0.2, 2)) return ack && ack({ ok: false, error: "Slow down." });
    const d = data || {};
    const code = seekMakeCode();

    if (!code) return ack && ack({ ok: false, error: "No rooms free, try again." });

    const room = {
      code,
      host: socket.id,
      max: seekNum(d.maxPlayers, 2, SEEK_MAX_PLAYERS, 5),
      players: new Map(),
      phase: "lobby",
      blindT: SEEK_BLIND_TIME,
      timeLeft: SEEK_HUNT_TIME,
      tickTimer: null,
      crateTimer: null,
      claimed: null
    };

    seekRooms.set(code, room);
    room.players.set(socket.id, { id: socket.id, name: seekName(d.name), role: "hider", found: false, pos: null });
    seekSocketRoom.set(socket.id, code);
    socket.join(code);

    ack && ack({ ok: true, code, isHost: true, count: 1, max: room.max });
    seekNsp.to(code).emit("lobby", seekLobby(room));
  });

  socket.on("join", (data, ack) => {
    if (!takeTokens(socket, "seekJoin", 0.5, 3)) return ack && ack({ ok: false, error: "Slow down." });
    const d = data || {};
    const code = String(d.code || "").replace(/\D/g, "").slice(0, 4);
    const room = seekRooms.get(code);

    if (!room) return ack && ack({ ok: false, error: "No room with that code." });
    if (room.phase !== "lobby") return ack && ack({ ok: false, error: "That match is already running." });
    if (room.players.size >= room.max) return ack && ack({ ok: false, error: "Room is full." });

    room.players.set(socket.id, { id: socket.id, name: seekName(d.name), role: "hider", found: false, pos: null });
    seekSocketRoom.set(socket.id, code);
    socket.join(code);

    ack && ack({ ok: true, code, isHost: room.host === socket.id, count: room.players.size, max: room.max });
    seekNsp.to(code).emit("lobby", seekLobby(room));
  });

  socket.on("start", (data, ack) => {
    const room = seekRooms.get(seekSocketRoom.get(socket.id));

    if (!room || room.host !== socket.id) return ack && ack({ ok: false, error: "Only the host can start." });
    if (room.phase !== "lobby") return ack && ack({ ok: false, error: "Already running." });
    if (room.players.size < SEEK_MIN_PLAYERS) return ack && ack({ ok: false, error: "Need at least 2 players." });

    seekStartRound(seekNsp, room);
    ack && ack({ ok: true });
  });

  // Positions are relayed to the room and not stored beyond the last reported point.
  socket.on("state", (s) => {
    if (!takeTokens(socket, "seekState", 25, 50)) return;
    const code = seekSocketRoom.get(socket.id);
    if (!code || !s) return;

    const room = seekRooms.get(code);
    const me = room && room.players.get(socket.id);
    const x = seekNum(s.x, -1e4, 1e4, 0);
    const z = seekNum(s.z, -1e4, 1e4, 0);
    if (me) me.pos = { x, z };

    socket.volatile.to(code).emit("state", {
      id: socket.id,
      x, z,
      h: seekNum(s.h, -10, 10, 0),
      jy: seekNum(s.jy, -5, 20, 0),
      eye: seekNum(s.eye, 0, 3, 0.25),
      stance: ["stand", "crouch", "prone"].includes(s.stance) ? s.stance : "stand",
      moving: !!s.moving
    });
  });

  // Host picks a drop spot; the server relays it to everyone.
  socket.on("crateSpawn", (c) => {
    if (!takeTokens(socket, "seekCrate", 0.5, 2)) return;
    const code = seekSocketRoom.get(socket.id);
    const room = seekRooms.get(code);

    if (!room || room.host !== socket.id || room.phase !== "hunt" || !c) return;

    seekNsp.to(code).emit("crate", {
      id: String(c.id).slice(0, 24),
      x: seekNum(c.x, -1e4, 1e4, 0),
      z: seekNum(c.z, -1e4, 1e4, 0)
    });
  });

  // First claim wins.
  socket.on("claimCrate", (d) => {
    if (!takeTokens(socket, "seekClaim", 5, 10)) return;
    const code = seekSocketRoom.get(socket.id);
    const room = seekRooms.get(code);

    if (!room || room.phase !== "hunt" || !d || !room.claimed) return;

    const id = String(d.id).slice(0, 24);
    if (room.claimed.has(id)) return;

    room.claimed.add(id);
    seekNsp.to(code).emit("crateTaken", { id, by: socket.id });
  });

  // Flashbang detonation point; everyone applies the blast locally.
  socket.on("flashAt", (f) => {
    if (!takeTokens(socket, "seekFlash", 2, 4)) return;
    const code = seekSocketRoom.get(socket.id);
    if (!code || !f) return;

    seekNsp.to(code).emit("flashAt", {
      x: seekNum(f.x, -1e4, 1e4, 0),
      z: seekNum(f.z, -1e4, 1e4, 0),
      by: socket.id
    });
  });

  // Grapple hit: the server checks seeker, target, and rough range.
  // Range uses the last positions each client reported, so it stops casual cheating, not determined cheating.
  socket.on("catch", (d) => {
    if (!takeTokens(socket, "seekCatch", 5, 8)) return;
    const code = seekSocketRoom.get(socket.id);
    const room = seekRooms.get(code);

    if (!room || room.phase !== "hunt" || !d) return;

    const seeker = room.players.get(socket.id);
    const target = room.players.get(String(d.targetId));

    if (!seeker || seeker.role !== "seeker") return;
    if (!target || target.role !== "hider" || target.found) return;

    if (seeker.pos && target.pos) {
      const dist = Math.hypot(seeker.pos.x - target.pos.x, seeker.pos.z - target.pos.z);
      if (dist > SEEK_CATCH_RANGE) return;
    }

    target.found = true;
    seekNsp.to(code).emit("caught", { id: target.id });

    if (seekAliveHiders(room) === 0) seekEndRound(seekNsp, room, "seeker");
  });

  socket.on("quick", (data, ack) => {
    if (!takeTokens(socket, "seekQuick", 0.5, 2)) return ack && ack({ ok: false, error: "Slow down." });
    const d = data || {};
    const map = d.map === "kitchen" ? "kitchen" : "bedroom";
    if (seekSocketRoom.has(socket.id) || seekQueued.has(socket.id)) {
      return ack && ack({ ok: false, error: "Already in a match or queue." });
    }
    seekQueues[map].push({ id: socket.id, name: seekName(d.name) });
    seekQueued.set(socket.id, map);
    ack && ack({ ok: true, count: seekQueues[map].length, need: SEEK_QUICK_SIZE });
    seekQueueStatus(map);
    if (seekQueues[map].length >= SEEK_QUICK_SIZE) seekMakeQuickMatch(map);
  });

  socket.on("quickCancel", () => seekRemoveFromQueue(socket.id));

  socket.on("leave", () => seekLeave(socket));
  socket.on("disconnect", () => seekLeave(socket));
});

function seekQueueStatus(map) {
  const q = seekQueues[map];
  for (const entry of q) {
    const sock = seekNsp.sockets.get(entry.id);
    if (sock) sock.emit("queue", { map, count: q.length, need: SEEK_QUICK_SIZE });
  }
}

function seekRemoveFromQueue(socketId) {
  const map = seekQueued.get(socketId);
  if (!map) return;
  seekQueued.delete(socketId);
  seekQueues[map] = seekQueues[map].filter(e => e.id !== socketId);
  seekQueueStatus(map);
}

function seekMakeQuickMatch(map) {
  const group = seekQueues[map].splice(0, SEEK_QUICK_SIZE);
  const code = seekMakeCode();
  if (!code) { seekQueues[map].unshift(...group); return; }

  const room = {
    code, host: group[0].id, max: SEEK_QUICK_SIZE, map,
    players: new Map(), phase: "lobby",
    blindT: SEEK_BLIND_TIME, timeLeft: SEEK_HUNT_TIME,
    tickTimer: null, crateTimer: null, claimed: null
  };
  seekRooms.set(code, room);

  for (const entry of group) {
    seekQueued.delete(entry.id);
    const sock = seekNsp.sockets.get(entry.id);
    room.players.set(entry.id, { id: entry.id, name: entry.name, role: "hider", found: false, pos: null });
    seekSocketRoom.set(entry.id, code);
    if (sock) sock.join(code);
  }

  seekNsp.to(code).emit("matched", { code, map, countdown: SEEK_QUICK_COUNTDOWN_MS / 1000 });
  seekNsp.to(code).emit("lobby", seekLobby(room));
  seekQueueStatus(map);

  setTimeout(() => {
    const current = seekRooms.get(code);
    if (current && current.phase === "lobby" && current.players.size >= SEEK_MIN_PLAYERS) {
      seekStartRound(seekNsp, current);
    }
  }, SEEK_QUICK_COUNTDOWN_MS);
}

function seekLeave(socket) {
  seekRemoveFromQueue(socket.id);
  const code = seekSocketRoom.get(socket.id);
  seekSocketRoom.delete(socket.id);
  if (!code) return;

  const room = seekRooms.get(code);
  socket.leave(code);
  if (!room) return;

  room.players.delete(socket.id);
  seekNsp.to(code).emit("playerLeft", { id: socket.id });

  if (room.players.size === 0) {
    seekStopRoom(room);
    seekRooms.delete(code);
    return;
  }

  if (room.host === socket.id) room.host = [...room.players.keys()][0];

  if (room.phase !== "lobby" && room.players.size < SEEK_MIN_PLAYERS) {
    seekEndRound(seekNsp, room, "seeker");
  } else if (room.phase !== "lobby" && ![...room.players.values()].some(p => p.role === "seeker")) {
    seekEndRound(seekNsp, room, "hiders");
  } else if (room.phase !== "lobby" && seekAliveHiders(room) === 0) {
    seekEndRound(seekNsp, room, "seeker");
  } else {
    seekNsp.to(code).emit("lobby", seekLobby(room));
  }
}

// ---------- startup and shutdown ----------

server.listen(PORT, "0.0.0.0", () => {
  console.log(`LiteShot + SEEK server listening on port ${PORT}`);
});

function shutdown(signal) {
  console.log(`${signal} received, shutting down`);

  for (const room of rooms.values()) {
    stopRoomTimers(room);
  }

  for (const room of seekRooms.values()) {
    seekStopRoom(room);
  }

  io.close(() => {
    server.close(() => process.exit(0));
  });

  setTimeout(() => process.exit(0), 5000).unref();
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

process.on("unhandledRejection", (err) => {
  console.error("Unhandled rejection:", err);
});

// A crash leaves state inconsistent, so exit and let the host restart the process.
process.on("uncaughtException", (err) => {
  console.error("Uncaught exception, exiting:", err);
  process.exit(1);
});"use strict";

// GUNSHOT + SEEK multiplayer server (one game, one server).
//   GUNSHOT: default namespace, separate rooms per map and game mode.
//   SEEK:    "/seek" namespace, 4-digit private rooms.

const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

// ---------- config ----------

const PORT = Number(process.env.PORT) || 3000;
const MAP_IDS = ["og", "mini", "house"];
const CUSTOM_ID_RE = /^custom-[a-f0-9]{8}$/;
const MAX_CUSTOM_MAP_OBJECTS = 3000;
const MAX_CUSTOM_MAP_BYTES = 750000;
const MAX_PLAYERS_PER_ROOM = 64;
const MAX_PICKUP_SPOTS = 300;
const MAX_GUNSHOT_ROOMS = 200;

const MATCH_MS = 5 * 60 * 1000;
const MATCH_BREAK_MS = 10 * 1000;
const MAX_HP = 100;
const RESPAWN_MS = 2500;
const PICKUP_RESPAWN_MS = 20 * 1000;

// Hit validation. Damage caps match the client's weapon table (client file, GUNSHOTV20).
// Headshots multiply damage by 2.5 on the client, so the cap includes that.
const HEADSHOT_MULT = 2.5;
// Fire-rate limits (ms between shots) from the client's weapon table.
// PELLETS = how many hits one shot may land. Multi-target weapons get 64 so an area blast isn't rejected.
const WEAPON_FIRE_MS = {
  Rifle: 120, Pistol: 300, Shotgun: 500, Sniper: 900, Chaingun: 70,
  Revolver: 650, SMG: 90, TANK: 1000, Grenade: 1000, Melee: 500
};
const WEAPON_PELLETS = { Shotgun: 5, TANK: 64, Grenade: 64, Melee: 64 };
const WEAPON_MAX_DAMAGE = {
  Rifle: 18,
  Pistol: 25,
  Shotgun: 14,
  Sniper: 85,
  Chaingun: 12,
  Revolver: 60,
  SMG: 5,
  TANK: 80,
  Grenade: 80,
  Melee: 40
};

// Movement clamp. These are generous first-pass limits (units per second).
// Tune them by logging real movement from a normal play session.
const MAX_FOOT_SPEED = 150;
const MAX_VEHICLE_SPEED = 400;
const MAX_VERTICAL_SPEED = 200;
const MOVE_VIOLATIONS_BEFORE_RESYNC = 5;

// SEEK settings
const SEEK_BLIND_TIME = 20;
const SEEK_HUNT_TIME = 300;
const SEEK_CATCH_RANGE = 6.5;
const SEEK_MIN_PLAYERS = 2;
const SEEK_MAX_PLAYERS = 8;
const SEEK_CRATE_EVERY = 20;
const MAX_SEEK_ROOMS = 300;

// ---------- state ----------

const rooms = new Map();
const customMapRooms = new Map();
const seekRooms = new Map();      // code -> room
const seekSocketRoom = new Map(); // socket.id -> code
const SEEK_QUICK_SIZE = 5;            // quick match = 5 players
const SEEK_QUICK_COUNTDOWN_MS = 3000;
const seekQueues = { bedroom: [], kitchen: [] }; // map -> [{ id, name }]
const seekQueued = new Map();         // socket.id -> map

// ---------- app setup ----------

const app = express();
app.set("trust proxy", 1);

const server = http.createServer(app);

const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] },
  maxHttpBufferSize: 1e6,
  pingTimeout: 30000,
  pingInterval: 25000
});

// ---------- rate limiting ----------

// Token bucket per socket and per action. `rate` tokens are added per second, up to `burst`.
// Returns false when the action should be dropped.
function takeTokens(socket, key, rate, burst, cost = 1) {
  const now = Date.now();
  if (!socket.data.buckets) socket.data.buckets = {};
  const b = socket.data.buckets[key] || { t: now, n: burst };
  b.n = Math.min(burst, b.n + ((now - b.t) / 1000) * rate);
  b.t = now;
  socket.data.buckets[key] = b;
  if (b.n < cost) return false;
  b.n -= cost;
  return true;
}

// ---------- LiteShot helpers ----------

function obj(value) {
  return value && typeof value === "object" ? value : {};
}

function num(value, fallback = 0) {
  const n = Number(value);
  return Number.isFinite(n) ? n : fallback;
}

function cleanMode(value) {
  return value === "1v1" || value === "2v2" || value === "coop" ? value : "ffa";
}

function roomKeyFor(mapName, mode) {
  return `${mapName}::${mode}`;
}

function cleanMap(value) {
  if (typeof value === "string") {
    if (MAP_IDS.includes(value)) return value;
    if (CUSTOM_ID_RE.test(value)) return value;
  }
  return "og";
}

function isCustom(mapName) {
  return mapName.startsWith("custom-");
}

function cleanName(value) {
  if (typeof value !== "string") return "Player";
  return value.replace(/[<>]/g, "").trim().slice(0, 20) || "Player";
}

function cleanColor(value) {
  const color = Number(value);
  return Number.isFinite(color) ? color >>> 0 : 0x00ffcc;
}

function getRoom(mapName, mode = "ffa") {
  let room = rooms.get(mapName);

  if (!room) {
    room = {
      players: new Map(),
      mode,
      capacity: mode === "1v1" ? 2 : mode === "2v2" ? 4 : MAX_PLAYERS_PER_ROOM,
      vehicles: new Map(),
      pickups: null,
      takenPickups: new Map(),
      match: null
    };

    rooms.set(mapName, room);
  }

  return room;
}

function newPlayer(id, mapName, team = 0) {
  return {
    id,
    map: mapName,
    team,
    name: "Player",
    color: 0x00ffcc,
    visor: null,
    helmet: null,
    armor: null,
    emblem: null,
    x: 0,
    y: 0,
    z: 0,
    yaw: 0,
    movedAt: 0,
    stance: "stand",
    aiming: false,
    airborne: false,
    moveViolations: 0,
    hp: MAX_HP,
    kills: 0,
    deaths: 0,
    alive: true,
    announced: false,
    respawnTimer: null,
    vehicleId: null
  };
}

function publicPlayer(p) {
  return {
    id: p.id,
    name: p.name,
    color: p.color,
    visor: p.visor,
    helmet: p.helmet,
    armor: p.armor,
    emblem: p.emblem,
    map: p.map,
    team: p.team,
    x: p.x,
    y: p.y,
    z: p.z,
    yaw: p.yaw,
    hp: p.hp,
    kills: p.kills,
    deaths: p.deaths,
    alive: p.alive,
    stance: p.stance,
    aiming: p.aiming,
    airborne: p.airborne
  };
}

function ctxOf(socket) {
  const mapName = socket.data.mapName;
  const room = rooms.get(mapName);
  const me = room && room.players.get(socket.id);

  return room && me ? { mapName, room, me } : null;
}

function safe(name, fn) {
  return (...args) => {
    try {
      fn(...args);
    } catch (err) {
      console.error(`Handler "${name}" failed:`, err);
    }
  };
}

function pickupKey(kind, id) {
  return `${String(kind)}|${String(id)}`;
}

function releaseVehicleOf(mapName, room, socketId) {
  for (const v of room.vehicles.values()) {
    if (v.riderId === socketId) {
      v.riderId = null;
      io.to(mapName).emit("vehicleChanged", { ...v });
    }
  }
}

// ---------- LiteShot match ----------

function startMatch(mapName) {
  const room = rooms.get(mapName);

  if (!room || room.match) return;

  if (room.mode !== "ffa" && room.players.size < room.capacity) {
    io.to(mapName).emit("matchWaiting", {
      mode: room.mode,
      needed: room.capacity,
      players: room.players.size
    });

    return;
  }

  room.match = {
    endsAt: Date.now() + MATCH_MS,
    timer: setTimeout(() => endMatch(mapName), MATCH_MS),
    breakTimer: null
  };

  io.to(mapName).emit("matchStart", {
    msRemaining: MATCH_MS,
    mode: room.mode,
    players: room.players.size,
    capacity: room.capacity
  });
}

function endMatch(mapName) {
  const room = rooms.get(mapName);

  if (!room || !room.match) return;

  clearTimeout(room.match.timer);
  room.match = null;

  const scores = [...room.players.values()]
    .map((p) => ({
      id: p.id,
      name: p.name,
      kills: p.kills,
      deaths: p.deaths
    }))
    .sort((a, b) => b.kills - a.kills);

  const teamScores =
    room.mode === "2v2" || room.mode === "1v1"
      ? [1, 2].map(team => ({
          team,
          kills: [...room.players.values()]
            .filter(p => p.team === team)
            .reduce((sum, p) => sum + p.kills, 0)
        }))
      : [];

  io.to(mapName).emit("matchEnd", {
    scores,
    mode: room.mode,
    teamScores
  });

  for (const p of room.players.values()) {
    p.kills = 0;
    p.deaths = 0;
    p.hp = MAX_HP;
    p.alive = true;
  }

  const breakTimer = setTimeout(() => {
    const current = rooms.get(mapName);

    if (current && current.players.size > 0 && !current.match) {
      startMatch(mapName);
    }
  }, MATCH_BREAK_MS);

  room.breakTimer = breakTimer;
}

// ---------- WIPEOUT co-op (server-run waves) ----------
// Not wired into the current client (no wipe* listeners in GUNSHOTV20.html).
// Kept for later; it only runs for mode "coop".

const WIPE_FIRST_BREAK_MS = 4000;
const WIPE_NEXT_BREAK_MS = 10000;
const WIPE_OVERRUN_BREAK_MS = 5000;
const WIPE_SPAWN_GAP_MS = 900;

function wipeStart(mapName, room) {
  room.wipe = {
    phase: "break", wave: 0, queue: 0, lastSpawn: 0,
    nextAt: Date.now() + WIPE_FIRST_BREAK_MS,
    host: null, spots: [], bots: new Map(), seq: 0,
    timer: setInterval(() => wipeTick(mapName), 250),
    stateTimer: setInterval(() => wipeBroadcast(mapName), 500)
  };
}

function wipeStop(room) {
  if (!room.wipe) return;
  clearInterval(room.wipe.timer);
  clearInterval(room.wipe.stateTimer);
  room.wipe = null;
}

// Host = the client that runs bot AI and reports bot positions.
function wipeAssignHost(mapName, room) {
  const w = room.wipe;
  if (!w) return;
  if (!w.host || !room.players.has(w.host)) {
    w.host = room.players.size ? [...room.players.keys()][0] : null;
  }
  for (const id of room.players.keys()) {
    io.to(id).emit("wipeRole", { host: id === w.host });
  }
}

function wipeSpawnOne(mapName, room, boss) {
  const w = room.wipe;
  const spot = w.spots[Math.floor(Math.random() * w.spots.length)];
  const shooter = boss ? true : Math.random() < Math.min(0.7, 0.2 + w.wave * 0.08);
  const hp = boss ? 900 + w.wave * 80 : 100 + w.wave * 10;
  const id = "b" + (++w.seq);
  w.bots.set(id, { id, hp, boss, shooter });
  if (!boss) w.queue--;
  io.to(mapName).emit("wipeSpawn", {
    id, x: spot.x, y: spot.y || 0, z: spot.z, shooter, boss, hp, wave: w.wave
  });
}

function wipeTick(mapName) {
  const room = rooms.get(mapName);
  if (!room || !room.wipe) return;
  const w = room.wipe;
  const now = Date.now();

  if (w.phase === "break") {
    if (now >= w.nextAt && w.spots.length > 0) {
      w.wave++;
      w.phase = "fight";
      w.queue = Math.min(24, 3 + w.wave * 2);
      w.lastSpawn = 0;
      const boss = w.wave % 5 === 0;
      io.to(mapName).emit("wipeWave", { wave: w.wave, boss });
      if (boss) wipeSpawnOne(mapName, room, true);
    }
    return;
  }

  if (w.queue > 0 && now - w.lastSpawn >= WIPE_SPAWN_GAP_MS) {
    w.lastSpawn = now;
    wipeSpawnOne(mapName, room, false);
  }

  if (w.queue === 0 && w.bots.size === 0) {
    w.phase = "break";
    w.nextAt = now + WIPE_NEXT_BREAK_MS;
    io.to(mapName).emit("wipeCleared", { wave: w.wave });
  }
}

function wipeBroadcast(mapName) {
  const room = rooms.get(mapName);
  if (!room || !room.wipe) return;
  const w = room.wipe;
  io.to(mapName).emit("wipeState", {
    phase: w.phase,
    wave: w.wave,
    queue: w.queue,
    alive: w.bots.size,
    nextIn: Math.max(0, w.nextAt - Date.now())
  });
}

function wipeOverrun(mapName, room) {
  const w = room.wipe;
  if (!w) return;
  w.bots.clear();
  w.queue = 0;
  w.wave = 0;
  w.phase = "break";
  w.nextAt = Date.now() + WIPE_OVERRUN_BREAK_MS;
  io.to(mapName).emit("wipeClear");
  io.to(mapName).emit("wipeOverrun");
}

function stopRoomTimers(room) {
  wipeStop(room);
  if (room.match) {
    clearTimeout(room.match.timer);
    room.match = null;
  }

  if (room.breakTimer) {
    clearTimeout(room.breakTimer);
    room.breakTimer = null;
  }
}

// ---------- LiteShot combat ----------

function killPlayer(mapName, room, victim, killer, weapon) {
  victim.alive = false;
  victim.hp = 0;
  victim.deaths += 1;
  killer.kills += 1;

  releaseVehicleOf(mapName, room, victim.id);

  io.to(mapName).emit("playerDown", {
    victimId: victim.id,
    killerId: killer.id,
    victimName: victim.name,
    killerName: killer.name,
    weapon
  });

  if (room.mode === "coop") wipeOverrun(mapName, room);

  clearTimeout(victim.respawnTimer);

  victim.respawnTimer = setTimeout(() => {
    victim.alive = true;
    victim.hp = MAX_HP;
    victim.movedAt = 0;          // allow the client's new spawn position without a jump check
    victim.moveViolations = 0;
    victim.respawnTimer = null;
  }, RESPAWN_MS);
}

// ---------- LiteShot custom maps ----------

function safeLevel(level) {
  if (
    !level ||
    typeof level !== "object" ||
    !Array.isArray(level.objects) ||
    level.objects.length > MAX_CUSTOM_MAP_OBJECTS
  ) {
    return null;
  }

  const objects = [];

  for (const o of level.objects) {
    if (!o || typeof o !== "object") continue;

    const vehicle =
      o.vehicle == null
        ? null
        : Math.max(0, Math.min(2, num(o.vehicle)));

    objects.push({
      x: num(o.x),
      z: num(o.z),
      type: Math.max(0, Math.min(5, num(o.type))),
      color: cleanColor(o.color ?? 0x4488ff),
      vehicle,
      rotation: num(o.rotation)
    });
  }

  const result = {
    name: String(level.name || "Custom Level").slice(0, 80),
    arenaSize: Math.max(60, Math.min(1200, num(level.arenaSize, 300))),
    objects
  };

  const bytes = Buffer.byteLength(JSON.stringify(result), "utf8");

  return bytes <= MAX_CUSTOM_MAP_BYTES ? result : null;
}

// ---------- SEEK helpers ----------

function seekMakeCode() {
  if (seekRooms.size >= MAX_SEEK_ROOMS) return null;
  for (let i = 0; i < 200; i++) {
    const c = String(1000 + Math.floor(Math.random() * 9000));
    if (!seekRooms.has(c)) return c;
  }
  return null;
}

function seekName(v) {
  return (typeof v === "string" ? v.replace(/[<>]/g, "").trim().slice(0, 12) : "") || "PLAYER";
}

function seekNum(v, lo, hi, d) {
  const n = Number(v);
  return Number.isFinite(n) ? Math.max(lo, Math.min(hi, n)) : d;
}

function seekLobby(room) {
  return {
    code: room.code,
    host: room.host,
    max: room.max,
    count: room.players.size,
    players: [...room.players.values()].map(p => ({ id: p.id, name: p.name }))
  };
}

function seekResetToLobby(room) {
  clearInterval(room.tickTimer);
  clearInterval(room.crateTimer);
  room.tickTimer = null;
  room.crateTimer = null;
  room.phase = "lobby";
  room.claimed = null;
  for (const p of room.players.values()) {
    p.role = "hider";
    p.found = false;
  }
}

function seekEndRound(nsp, room, winner) {
  if (room.phase === "lobby") return;
  nsp.to(room.code).emit("roundEnd", { winner });
  seekResetToLobby(room);
  nsp.to(room.code).emit("lobby", seekLobby(room));
}

function seekAliveHiders(room) {
  return [...room.players.values()].filter(p => p.role === "hider" && !p.found).length;
}

function seekStartRound(nsp, room) {
  const ids = [...room.players.keys()];
  const seekerId = ids[Math.floor(Math.random() * ids.length)];

  for (const p of room.players.values()) {
    p.role = p.id === seekerId ? "seeker" : "hider";
    p.found = false;
  }

  room.phase = "blind";
  room.blindT = SEEK_BLIND_TIME;
  room.timeLeft = SEEK_HUNT_TIME;
  room.claimed = new Set();

  nsp.to(room.code).emit("roundStart", {
    blindT: room.blindT,
    timeLeft: room.timeLeft,
    players: [...room.players.values()].map(p => ({ id: p.id, name: p.name, role: p.role }))
  });

  clearInterval(room.tickTimer);
  room.tickTimer = setInterval(() => {
    if (room.phase === "blind") {
      room.blindT -= 1;
      if (room.blindT <= 0) {
        room.phase = "hunt";
        nsp.to(room.code).emit("phase", { phase: "hunt" });
      }
    } else if (room.phase === "hunt") {
      room.timeLeft -= 1;
      if (room.timeLeft <= 0) {
        seekEndRound(nsp, room, "hiders");
        return;
      }
    }

    if (room.phase !== "lobby") {
      nsp.to(room.code).emit("tick", { phase: room.phase, blindT: room.blindT, timeLeft: room.timeLeft });
    }
  }, 1000);

  clearInterval(room.crateTimer);
  room.crateTimer = setInterval(() => {
    if (room.phase !== "hunt") return;
    const hostSock = nsp.sockets.get(room.host);
    if (hostSock) hostSock.emit("dropCrate");
  }, SEEK_CRATE_EVERY * 1000);
}

function seekStopRoom(room) {
  clearInterval(room.tickTimer);
  clearInterval(room.crateTimer);
  room.tickTimer = null;
  room.crateTimer = null;
}

// ---------- HTTP ----------

app.get("/", (req, res) => {
  res.status(200).send("GUNSHOT + SEEK multiplayer server is running.");
});

app.get("/health", (req, res) => {
  res.json({
    status: "ok",
    games: ["GUNSHOT", "SEEK"],
    onlineModes: ["ffa", "1v1", "2v2"],
    players: io.engine.clientsCount,
    rooms: rooms.size,
    seekRooms: seekRooms.size,
    hostedCustomMaps: customMapRooms.size
  });
});

// Live GUNSHOT room state, including which online modes are currently active.
app.get("/status", (req, res) => {
  const activeRooms = [...rooms.entries()].map(([key, room]) => ({
    room: key,
    map: key.split("::")[0],
    mode: room.mode,
    players: room.players.size,
    capacity: room.capacity,
    state: room.match ? "ongoing" : (room.mode === "ffa" || room.players.size >= room.capacity ? "ready" : "waiting"),
    msRemaining: room.match ? Math.max(0, room.match.endsAt - Date.now()) : 0
  }));
  res.json({ status: "ok", activeRooms });
});

// ---------- LiteShot sockets (default namespace) ----------

io.on("connection", (socket) => {
  const baseMapName = cleanMap(socket.handshake.query?.map);
  const mode = cleanMode(socket.handshake.query?.mode);
  const mapName = roomKeyFor(baseMapName, mode);

  const existing = rooms.get(mapName);

  const capacity =
    mode === "1v1" ? 2 :
    mode === "2v2" ? 4 :
    MAX_PLAYERS_PER_ROOM;

  if (existing && existing.players.size >= capacity) {
    socket.emit("serverFull", {
      map: baseMapName,
      mode
    });

    socket.disconnect(true);
    return;
  }

  if (!existing && rooms.size >= MAX_GUNSHOT_ROOMS) {
    socket.emit("serverFull", { map: baseMapName, mode });
    socket.disconnect(true);
    return;
  }

  const room = getRoom(mapName, mode);
  if (mode === "coop" && !room.wipe) wipeStart(mapName, room);

  const team =
    mode === "1v1" || mode === "2v2"
      ? (
          [...room.players.values()].filter(p => p.team === 1).length <=
          [...room.players.values()].filter(p => p.team === 2).length
            ? 1
            : 2
        )
      : 0;

  socket.data.mapName = mapName;
  socket.data.baseMapName = baseMapName;
  socket.data.mode = mode;
  socket.data.playerName = "Player";

  socket.join(mapName);

  room.players.set(
    socket.id,
    newPlayer(socket.id, baseMapName, team)
  );
  if (room.wipe) wipeAssignHost(mapName, room);

  function sendCustomMap() {
    if (!isCustom(baseMapName)) return;

    const published = customMapRooms.get(baseMapName);

    if (published) {
      socket.emit("customMapData", {
        roomId: baseMapName,
        level: published.level
      });
    } else {
      socket.emit("customMapMissing", {
        roomId: baseMapName
      });
    }
  }

  sendCustomMap();

  socket.on("requestCustomMap", safe("requestCustomMap", (data) => {
    if (!takeTokens(socket, "customReq", 0.5, 2)) return;
    const roomId = obj(data).roomId || baseMapName;

    if (roomId !== baseMapName || !isCustom(roomId)) return;

    sendCustomMap();
  }));

  socket.on("hostCustomMap", safe("hostCustomMap", (data) => {
    if (!takeTokens(socket, "customHost", 0.2, 1)) return;
    const d = obj(data);

    if (!isCustom(baseMapName) || d.roomId !== baseMapName) return;

    const level = safeLevel(d.level);

    if (!level) {
      socket.emit("customMapHostError", {
        reason: "Invalid map or map exceeds the size limit."
      });

      return;
    }

    const current = customMapRooms.get(baseMapName);

    if (current && current.hostSocketId !== socket.id) {
      socket.emit("customMapHostError", {
        reason: "Another player is hosting this map."
      });

      return;
    }

    customMapRooms.set(baseMapName, {
      hostSocketId: socket.id,
      level,
      publishedAt: Date.now()
    });

    socket.emit("customMapHostAck", {
      roomId: baseMapName
    });

    socket.to(mapName).emit("customMapData", {
      roomId: baseMapName,
      level
    });
  }));

  socket.on("setIdentity", safe("setIdentity", (data) => {
    if (!takeTokens(socket, "identity", 1, 5)) return;
    const ctx = ctxOf(socket);

    if (!ctx) return;

    const { room: r, me } = ctx;
    const d = obj(data);

    Object.assign(me, {
      name: cleanName(d.name),
      color: cleanColor(d.color),
      visor: d.visor ?? null,
      helmet: d.helmet ?? null,
      armor: d.armor ?? null,
      emblem: d.emblem ?? null
    });

    socket.data.playerName = me.name;

    if (!me.announced) {
      me.announced = true;

      const others = {};

      for (const [id, p] of r.players) {
        if (id !== socket.id) {
          others[id] = publicPlayer(p);
        }
      }

      socket.emit("currentPlayers", others);

      socket.to(mapName).emit("newPlayer", publicPlayer(me));

      socket.emit("vehicleStates", [...r.vehicles.values()]);

      if (r.pickups) {
        socket.emit("pickupState", r.pickups);

        for (const t of r.takenPickups.values()) {
          socket.emit("pickupTaken", {
            kind: t.kind,
            id: t.id
          });
        }
      } else {
        socket.emit("requestPickupSpots");
      }

      if (r.match) {
        socket.emit("matchStart", {
          msRemaining: Math.max(0, r.match.endsAt - Date.now()),
          mode: r.mode,
          players: r.players.size,
          capacity: r.capacity
        });
      } else {
        if (r.mode === "ffa" || r.players.size >= r.capacity) {
          startMatch(mapName);
        } else {
          io.to(mapName).emit("matchWaiting", {
            mode: r.mode,
            needed: r.capacity,
            players: r.players.size
          });
        }
      }
    } else {
      io.to(mapName).emit("playerIdentity", publicPlayer(me));
    }
  }));

  socket.on("playerMovement", safe("playerMovement", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx) return;
    if (!takeTokens(socket, "move", 40, 80)) return;

    const d = obj(data);
    const { me } = ctx;

    const x = num(d.x);
    const y = num(d.y);
    const z = num(d.z);
    const now = Date.now();

    // Movement clamp: reject jumps faster than a player could travel.
    // After several rejections in a row, accept the new position (covers respawns and lag spikes).
    if (me.movedAt) {
      const dt = Math.min(2, (now - me.movedAt) / 1000) + 0.25;
      const maxFlat = (me.vehicleId ? MAX_VEHICLE_SPEED : MAX_FOOT_SPEED) * dt;
      const maxVert = MAX_VERTICAL_SPEED * dt;
      const tooFast =
        Math.hypot(x - me.x, z - me.z) > maxFlat ||
        Math.abs(y - me.y) > maxVert;

      if (tooFast && me.moveViolations < MOVE_VIOLATIONS_BEFORE_RESYNC) {
        me.moveViolations += 1;
        return;
      }
      me.moveViolations = tooFast ? me.moveViolations : 0;
    }

    me.x = x;
    me.y = y;
    me.z = z;
    me.yaw = num(d.yaw);
    me.movedAt = now;
    me.stance = ["stand", "crouch", "prone"].includes(d.stance) ? d.stance : "stand";
    me.aiming = !!d.aiming;
    me.airborne = !!d.airborne;

    socket.to(mapName).emit("playerMoved", {
      id: me.id,
      x: me.x,
      y: me.y,
      z: me.z,
      yaw: me.yaw,
      stance: me.stance,
      aiming: me.aiming,
      airborne: me.airborne
    });
  }));

  socket.on("hitPlayer", safe("hitPlayer", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx) return;
    if (!takeTokens(socket, "hit", 25, 40)) return;

    const d = obj(data);
    const { room: r, me } = ctx;

    const target = r.players.get(String(d.targetId));

    if (!target || target.id === me.id || !target.alive || !me.alive) {
      return;
    }

    // Prevent friendly fire in team modes.
    if (r.mode !== "ffa" && r.mode !== "coop" && target.team === me.team) {
      return;
    }

    // Weapon must be a known name, and damage must fit that weapon (headshots included).
    const weapon = String(d.weapon || "Unknown").slice(0, 20);
    const cap = WEAPON_MAX_DAMAGE[weapon];

    if (cap === undefined) return;

    const damage = Math.max(0, num(d.damage));

    if (damage <= 0 || damage > Math.ceil(cap * HEADSHOT_MULT)) return;

    // Fire-rate check: a new shot must wait out the weapon's cooldown; hits per shot are capped by pellets.
    const now = Date.now();
    const fireMs = WEAPON_FIRE_MS[weapon];
    const pellets = WEAPON_PELLETS[weapon] || 1;
    let shot = me.shot;
    if (!shot || shot.weapon !== weapon || now - shot.at >= fireMs * 0.8) {
      shot = { weapon, at: now, hits: 0 };
      me.shot = shot;
    }
    if (shot.hits >= pellets) return;
    shot.hits += 1;

    target.hp = Math.max(0, target.hp - damage);

    io.to(target.id).emit("playerHit", {
      damage,
      attackerId: me.id,
      weapon
    });

    if (target.hp <= 0) {
      killPlayer(mapName, r, target, me, weapon);
    }
  }));

  socket.on("playerDied", () => {});

  socket.on("restartMatch", safe("restartMatch", () => {
    if (!ctxOf(socket)) return;
    if (!takeTokens(socket, "restart", 0.2, 1)) return;

    startMatch(mapName);
  }));

  socket.on("chat", safe("chat", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx) return;
    if (!takeTokens(socket, "chat", 0.7, 3)) return;

    const raw =
      typeof data === "string"
        ? data
        : obj(data).text ?? obj(data).message;

    if (typeof raw !== "string") return;

    const text = raw.replace(/[<>]/g, "").trim().slice(0, 140);

    if (!text) return;

    io.to(mapName).emit("chat", {
      id: socket.id,
      name: ctx.me.name,
      text,
      time: Date.now()
    });
  }));

  socket.on("pickupSpots", safe("pickupSpots", (spots) => {
    const ctx = ctxOf(socket);

    if (!ctx || ctx.room.pickups || !Array.isArray(spots)) return;

    ctx.room.pickups = spots
      .filter((s) => s && typeof s === "object")
      .slice(0, MAX_PICKUP_SPOTS);

    ctx.room.takenPickups.clear();

    io.to(mapName).emit("pickupState", ctx.room.pickups);
  }));

  socket.on("pickupTaken", safe("pickupTaken", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx || !ctx.room.pickups) return;
    if (!takeTokens(socket, "pickup", 5, 10)) return;

    const d = obj(data);

    if (d.kind == null || d.id == null) return;

    const exists = ctx.room.pickups.some(
      (p) => p.kind === d.kind && String(p.id) === String(d.id)
    );

    if (!exists) return;

    const key = pickupKey(d.kind, d.id);

    if (ctx.room.takenPickups.has(key)) return;

    const r = ctx.room;

    r.takenPickups.set(key, {
      kind: d.kind,
      id: d.id
    });

    socket.to(mapName).emit("pickupTaken", {
      kind: d.kind,
      id: d.id
    });

    setTimeout(() => {
      if (rooms.get(mapName) !== r) return;

      r.takenPickups.delete(key);

      io.to(mapName).emit("pickupRespawn", {
        kind: d.kind,
        id: d.id
      });
    }, PICKUP_RESPAWN_MS);
  }));

  socket.on("mountVehicle", safe("mountVehicle", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx) return;
    if (!takeTokens(socket, "mount", 2, 5)) return;

    const { room: r, me } = ctx;

    const rawId = obj(data).id;

    if (rawId == null) return;

    const key = String(rawId);

    let v = r.vehicles.get(key);

    if (!v) {
      v = {
        id: rawId,
        riderId: null,
        x: 0,
        z: 0
      };

      r.vehicles.set(key, v);
    }

    if (v.riderId && v.riderId !== socket.id) {
      socket.emit("mountDenied", {
        id: rawId
      });

      return;
    }

    releaseVehicleOf(mapName, r, socket.id);

    v.riderId = socket.id;
    me.vehicleId = key;

    io.to(mapName).emit("vehicleChanged", { ...v });
  }));

  socket.on("dismountVehicle", safe("dismountVehicle", (data) => {
    const ctx = ctxOf(socket);

    if (!ctx) return;
    if (!takeTokens(socket, "mount", 2, 5)) return;

    const { room: r } = ctx;
    const d = obj(data);

    const v = r.vehicles.get(String(d.id));

    if (!v || v.riderId !== socket.id) return;

    v.riderId = null;
    v.x = num(d.x, v.x);
    v.z = num(d.z, v.z);

    ctx.me.vehicleId = null;

    io.to(mapName).emit("vehicleChanged", { ...v });
  }));

  // Co-op wave events (not used by the current client; see the WIPEOUT note above).
  socket.on("wipeSpots", safe("wipeSpots", (spots) => {
    const ctx = ctxOf(socket);
    if (!ctx || !ctx.room.wipe || ctx.room.wipe.host !== socket.id || !Array.isArray(spots)) return;
    ctx.room.wipe.spots = spots.slice(0, 60)
      .map(p => ({ x: num(p && p.x), z: num(p && p.z), y: num(p && p.y) }));
  }));

  socket.on("wipeHp", safe("wipeHp", (data) => {
    const ctx = ctxOf(socket);
    if (!ctx || !ctx.room.wipe) return;
    const d = obj(data);
    const w = ctx.room.wipe;
    const bot = w.bots.get(String(d.id));
    if (!bot) return;
    const hp = num(d.hp, bot.hp);
    if (hp >= bot.hp) return;
    bot.hp = hp;
    if (bot.hp <= 0) {
      w.bots.delete(bot.id);
      io.to(mapName).emit("wipeDown", { id: bot.id });
    }
  }));

  socket.on("wipePos", safe("wipePos", (arr) => {
    const ctx = ctxOf(socket);
    if (!ctx || !ctx.room.wipe || ctx.room.wipe.host !== socket.id || !Array.isArray(arr)) return;
    socket.volatile.to(mapName).emit("wipePos", arr.slice(0, 40).map(p => ({
      id: String(p && p.id), x: num(p && p.x), y: num(p && p.y), z: num(p && p.z), r: num(p && p.r)
    })));
  }));

  socket.on("disconnect", () => {
    try {
      const r = rooms.get(mapName);

      if (r) {
        const me = r.players.get(socket.id);

        if (me) {
          clearTimeout(me.respawnTimer);
        }

        releaseVehicleOf(mapName, r, socket.id);

        r.players.delete(socket.id);
        if (r.wipe) wipeAssignHost(mapName, r);

        socket.to(mapName).emit("playerDisconnected", socket.id);

        if (r.mode !== "ffa" && r.match && r.players.size < r.capacity) {
          stopRoomTimers(r);

          io.to(mapName).emit("matchWaiting", {
            mode: r.mode,
            needed: r.capacity,
            players: r.players.size
          });
        }

        if (r.players.size === 0) {
          stopRoomTimers(r);

          if (MAP_IDS.includes(mapName)) {
            r.pickups = null;
            r.takenPickups.clear();
            r.vehicles.clear();
          } else {
            rooms.delete(mapName);
          }
        }
      }

      if (isCustom(baseMapName)) {
        const published = customMapRooms.get(baseMapName);

        if (published && published.hostSocketId === socket.id) {
          customMapRooms.delete(baseMapName);

          socket.to(mapName).emit("customMapMissing", {
            roomId: baseMapName
          });
        }
      }

      console.log(
        "Player disconnected:",
        socket.id,
        "from",
        baseMapName,
        mode
      );
    } catch (err) {
      console.error("Disconnect cleanup failed:", err);
    }
  });
});

// ---------- SEEK sockets ("/seek" namespace) ----------

const seekNsp = io.of("/seek");

seekNsp.on("connection", (socket) => {
  socket.on("create", (data, ack) => {
    if (!takeTokens(socket, "seekRoom", 0.2, 2)) return ack && ack({ ok: false, error: "Slow down." });
    const d = data || {};
    const code = seekMakeCode();

    if (!code) return ack && ack({ ok: false, error: "No rooms free, try again." });

    const room = {
      code,
      host: socket.id,
      max: seekNum(d.maxPlayers, 2, SEEK_MAX_PLAYERS, 5),
      players: new Map(),
      phase: "lobby",
      blindT: SEEK_BLIND_TIME,
      timeLeft: SEEK_HUNT_TIME,
      tickTimer: null,
      crateTimer: null,
      claimed: null
    };

    seekRooms.set(code, room);
    room.players.set(socket.id, { id: socket.id, name: seekName(d.name), role: "hider", found: false, pos: null });
    seekSocketRoom.set(socket.id, code);
    socket.join(code);

    ack && ack({ ok: true, code, isHost: true, count: 1, max: room.max });
    seekNsp.to(code).emit("lobby", seekLobby(room));
  });

  socket.on("join", (data, ack) => {
    if (!takeTokens(socket, "seekJoin", 0.5, 3)) return ack && ack({ ok: false, error: "Slow down." });
    const d = data || {};
    const code = String(d.code || "").replace(/\D/g, "").slice(0, 4);
    const room = seekRooms.get(code);

    if (!room) return ack && ack({ ok: false, error: "No room with that code." });
    if (room.phase !== "lobby") return ack && ack({ ok: false, error: "That match is already running." });
    if (room.players.size >= room.max) return ack && ack({ ok: false, error: "Room is full." });

    room.players.set(socket.id, { id: socket.id, name: seekName(d.name), role: "hider", found: false, pos: null });
    seekSocketRoom.set(socket.id, code);
    socket.join(code);

    ack && ack({ ok: true, code, isHost: room.host === socket.id, count: room.players.size, max: room.max });
    seekNsp.to(code).emit("lobby", seekLobby(room));
  });

  socket.on("start", (data, ack) => {
    const room = seekRooms.get(seekSocketRoom.get(socket.id));

    if (!room || room.host !== socket.id) return ack && ack({ ok: false, error: "Only the host can start." });
    if (room.phase !== "lobby") return ack && ack({ ok: false, error: "Already running." });
    if (room.players.size < SEEK_MIN_PLAYERS) return ack && ack({ ok: false, error: "Need at least 2 players." });

    seekStartRound(seekNsp, room);
    ack && ack({ ok: true });
  });

  // Positions are relayed to the room and not stored beyond the last reported point.
  socket.on("state", (s) => {
    if (!takeTokens(socket, "seekState", 25, 50)) return;
    const code = seekSocketRoom.get(socket.id);
    if (!code || !s) return;

    const room = seekRooms.get(code);
    const me = room && room.players.get(socket.id);
    const x = seekNum(s.x, -1e4, 1e4, 0);
    const z = seekNum(s.z, -1e4, 1e4, 0);
    if (me) me.pos = { x, z };

    socket.volatile.to(code).emit("state", {
      id: socket.id,
      x, z,
      h: seekNum(s.h, -10, 10, 0),
      jy: seekNum(s.jy, -5, 20, 0),
      eye: seekNum(s.eye, 0, 3, 0.25),
      stance: ["stand", "crouch", "prone"].includes(s.stance) ? s.stance : "stand",
      moving: !!s.moving
    });
  });

  // Host picks a drop spot; the server relays it to everyone.
  socket.on("crateSpawn", (c) => {
    if (!takeTokens(socket, "seekCrate", 0.5, 2)) return;
    const code = seekSocketRoom.get(socket.id);
    const room = seekRooms.get(code);

    if (!room || room.host !== socket.id || room.phase !== "hunt" || !c) return;

    seekNsp.to(code).emit("crate", {
      id: String(c.id).slice(0, 24),
      x: seekNum(c.x, -1e4, 1e4, 0),
      z: seekNum(c.z, -1e4, 1e4, 0)
    });
  });

  // First claim wins.
  socket.on("claimCrate", (d) => {
    if (!takeTokens(socket, "seekClaim", 5, 10)) return;
    const code = seekSocketRoom.get(socket.id);
    const room = seekRooms.get(code);

    if (!room || room.phase !== "hunt" || !d || !room.claimed) return;

    const id = String(d.id).slice(0, 24);
    if (room.claimed.has(id)) return;

    room.claimed.add(id);
    seekNsp.to(code).emit("crateTaken", { id, by: socket.id });
  });

  // Flashbang detonation point; everyone applies the blast locally.
  socket.on("flashAt", (f) => {
    if (!takeTokens(socket, "seekFlash", 2, 4)) return;
    const code = seekSocketRoom.get(socket.id);
    if (!code || !f) return;

    seekNsp.to(code).emit("flashAt", {
      x: seekNum(f.x, -1e4, 1e4, 0),
      z: seekNum(f.z, -1e4, 1e4, 0),
      by: socket.id
    });
  });

  // Grapple hit: the server checks seeker, target, and rough range.
  // Range uses the last positions each client reported, so it stops casual cheating, not determined cheating.
  socket.on("catch", (d) => {
    if (!takeTokens(socket, "seekCatch", 5, 8)) return;
    const code = seekSocketRoom.get(socket.id);
    const room = seekRooms.get(code);

    if (!room || room.phase !== "hunt" || !d) return;

    const seeker = room.players.get(socket.id);
    const target = room.players.get(String(d.targetId));

    if (!seeker || seeker.role !== "seeker") return;
    if (!target || target.role !== "hider" || target.found) return;

    if (seeker.pos && target.pos) {
      const dist = Math.hypot(seeker.pos.x - target.pos.x, seeker.pos.z - target.pos.z);
      if (dist > SEEK_CATCH_RANGE) return;
    }

    target.found = true;
    seekNsp.to(code).emit("caught", { id: target.id });

    if (seekAliveHiders(room) === 0) seekEndRound(seekNsp, room, "seeker");
  });

  socket.on("quick", (data, ack) => {
    if (!takeTokens(socket, "seekQuick", 0.5, 2)) return ack && ack({ ok: false, error: "Slow down." });
    const d = data || {};
    const map = d.map === "kitchen" ? "kitchen" : "bedroom";
    if (seekSocketRoom.has(socket.id) || seekQueued.has(socket.id)) {
      return ack && ack({ ok: false, error: "Already in a match or queue." });
    }
    seekQueues[map].push({ id: socket.id, name: seekName(d.name) });
    seekQueued.set(socket.id, map);
    ack && ack({ ok: true, count: seekQueues[map].length, need: SEEK_QUICK_SIZE });
    seekQueueStatus(map);
    if (seekQueues[map].length >= SEEK_QUICK_SIZE) seekMakeQuickMatch(map);
  });

  socket.on("quickCancel", () => seekRemoveFromQueue(socket.id));

  socket.on("leave", () => seekLeave(socket));
  socket.on("disconnect", () => seekLeave(socket));
});

function seekQueueStatus(map) {
  const q = seekQueues[map];
  for (const entry of q) {
    const sock = seekNsp.sockets.get(entry.id);
    if (sock) sock.emit("queue", { map, count: q.length, need: SEEK_QUICK_SIZE });
  }
}

function seekRemoveFromQueue(socketId) {
  const map = seekQueued.get(socketId);
  if (!map) return;
  seekQueued.delete(socketId);
  seekQueues[map] = seekQueues[map].filter(e => e.id !== socketId);
  seekQueueStatus(map);
}

function seekMakeQuickMatch(map) {
  const group = seekQueues[map].splice(0, SEEK_QUICK_SIZE);
  const code = seekMakeCode();
  if (!code) { seekQueues[map].unshift(...group); return; }

  const room = {
    code, host: group[0].id, max: SEEK_QUICK_SIZE, map,
    players: new Map(), phase: "lobby",
    blindT: SEEK_BLIND_TIME, timeLeft: SEEK_HUNT_TIME,
    tickTimer: null, crateTimer: null, claimed: null
  };
  seekRooms.set(code, room);

  for (const entry of group) {
    seekQueued.delete(entry.id);
    const sock = seekNsp.sockets.get(entry.id);
    room.players.set(entry.id, { id: entry.id, name: entry.name, role: "hider", found: false, pos: null });
    seekSocketRoom.set(entry.id, code);
    if (sock) sock.join(code);
  }

  seekNsp.to(code).emit("matched", { code, map, countdown: SEEK_QUICK_COUNTDOWN_MS / 1000 });
  seekNsp.to(code).emit("lobby", seekLobby(room));
  seekQueueStatus(map);

  setTimeout(() => {
    const current = seekRooms.get(code);
    if (current && current.phase === "lobby" && current.players.size >= SEEK_MIN_PLAYERS) {
      seekStartRound(seekNsp, current);
    }
  }, SEEK_QUICK_COUNTDOWN_MS);
}

function seekLeave(socket) {
  seekRemoveFromQueue(socket.id);
  const code = seekSocketRoom.get(socket.id);
  seekSocketRoom.delete(socket.id);
  if (!code) return;

  const room = seekRooms.get(code);
  socket.leave(code);
  if (!room) return;

  room.players.delete(socket.id);
  seekNsp.to(code).emit("playerLeft", { id: socket.id });

  if (room.players.size === 0) {
    seekStopRoom(room);
    seekRooms.delete(code);
    return;
  }

  if (room.host === socket.id) room.host = [...room.players.keys()][0];

  if (room.phase !== "lobby" && room.players.size < SEEK_MIN_PLAYERS) {
    seekEndRound(seekNsp, room, "seeker");
  } else if (room.phase !== "lobby" && ![...room.players.values()].some(p => p.role === "seeker")) {
    seekEndRound(seekNsp, room, "hiders");
  } else if (room.phase !== "lobby" && seekAliveHiders(room) === 0) {
    seekEndRound(seekNsp, room, "seeker");
  } else {
    seekNsp.to(code).emit("lobby", seekLobby(room));
  }
}

// ---------- startup and shutdown ----------

server.listen(PORT, "0.0.0.0", () => {
  console.log(`LiteShot + SEEK server listening on port ${PORT}`);
});

function shutdown(signal) {
  console.log(`${signal} received, shutting down`);

  for (const room of rooms.values()) {
    stopRoomTimers(room);
  }

  for (const room of seekRooms.values()) {
    seekStopRoom(room);
  }

  io.close(() => {
    server.close(() => process.exit(0));
  });

  setTimeout(() => process.exit(0), 5000).unref();
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

process.on("unhandledRejection", (err) => {
  console.error("Unhandled rejection:", err);
});

// A crash leaves state inconsistent, so exit and let the host restart the process.
process.on("uncaughtException", (err) => {
  console.error("Uncaught exception, exiting:", err);
  process.exit(1);
});
