"use strict";

// GUNSHOT V72 server: Postgres (Neon) storage for accounts, profiles and sessions.
//   GUNSHOT: default namespace, separate rooms per map and game mode.
//   1v1 and 2v2 players wait in a lobby queue and only enter the room once a full group is found.
//   SEEK:    "/seek" namespace, 4-digit private rooms.
// Requires the DATABASE_URL environment variable (set in Render's Environment settings).

const crypto = require("crypto");
const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const { Pool } = require("pg");

// ---------- config ----------

const PORT = Number(process.env.PORT) || 3000;
const MAP_IDS = ["og", "mini", "scrap", "dino", "forest", "slaughterhouse"];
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

const HEADSHOT_MULT = 2.5;
const WEAPON_FIRE_MS = {
  Rifle: 120, Pistol: 300, Shotgun: 500, Sniper: 900, Chaingun: 70,
  Revolver: 650, SMG: 90, TANK: 1000, Grenade: 1000, Melee: 500
};
const WEAPON_PELLETS = { Shotgun: 5, TANK: 64, Grenade: 64, Melee: 64 };
const WEAPON_MAX_DAMAGE = {
  Rifle: 18, Pistol: 25, Shotgun: 14, Sniper: 85, Chaingun: 12,
  Revolver: 60, SMG: 5, TANK: 80, Grenade: 80, Melee: 40, Bot: 60
};

const MAX_FOOT_SPEED = 150;
const MAX_VEHICLE_SPEED = 400;
const MAX_VERTICAL_SPEED = 200;
const MOVE_VIOLATIONS_BEFORE_RESYNC = 5;

const SEEK_BLIND_TIME = 20;
const SEEK_HUNT_TIME = 300;
const SEEK_GRAPPLE_RANGE = 18;
const SEEK_DRAG_CAPTURE_RANGE = 0.9;
const SEEK_DRAG_SPEED = 14;
const SEEK_MIN_PLAYERS = 2;
const SEEK_MAX_PLAYERS = 8;
const SEEK_CRATE_EVERY = 20;
const MAX_SEEK_ROOMS = 300;
const SEEK_QUICK_SIZE = 5;
const SEEK_QUICK_COUNTDOWN_MS = 3000;

const SESSION_MS = 30 * 24 * 60 * 60 * 1000;

// ---------- database ----------

if (!process.env.DATABASE_URL) {
  console.error("DATABASE_URL is not set. Add it in Render's Environment settings.");
  process.exit(1);
}

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false } // Neon requires SSL
});

const SCHEMA = `
  CREATE TABLE IF NOT EXISTS accounts (
    key TEXT PRIMARY KEY,
    username TEXT NOT NULL,
    salt TEXT NOT NULL,
    hash TEXT NOT NULL,
    profile_id TEXT NOT NULL,
    created_at BIGINT NOT NULL
  );
  CREATE TABLE IF NOT EXISTS profiles (
    id TEXT PRIMARY KEY,
    data JSONB NOT NULL
  );
  CREATE TABLE IF NOT EXISTS sessions (
    token TEXT PRIMARY KEY,
    key TEXT NOT NULL,
    expires BIGINT NOT NULL
  );
  CREATE TABLE IF NOT EXISTS friendships (
    user_key TEXT NOT NULL,
    friend_key TEXT NOT NULL,
    status TEXT NOT NULL,
    PRIMARY KEY (user_key, friend_key)
  );
`;

// In-memory copies, loaded from the database at startup. Writes go to the database too.
const accounts = new Map();   // lowercase username -> { username, salt, hash, profileId, createdAt }
const profiles = new Map();   // profile id -> { kills, deaths, matches, name, appearance, updatedAt }
const sessions = new Map();   // token -> { key, expires }
const dirtyProfiles = new Set();
let flushTimer = null;

function dbWarn(label) {
  return (err) => console.error(`${label} failed:`, err.message);
}

async function initDb() {
  await pool.query(SCHEMA);

  const acc = await pool.query("SELECT * FROM accounts");
  for (const r of acc.rows) {
    accounts.set(r.key, {
      username: r.username,
      salt: r.salt,
      hash: r.hash,
      profileId: r.profile_id,
      createdAt: Number(r.created_at)
    });
  }

  const prof = await pool.query("SELECT * FROM profiles");
  for (const r of prof.rows) profiles.set(r.id, r.data);

  await pool.query("DELETE FROM sessions WHERE expires < $1", [Date.now()]);
  const sess = await pool.query("SELECT * FROM sessions WHERE expires >= $1", [Date.now()]);
  for (const r of sess.rows) sessions.set(r.token, { key: r.key, expires: Number(r.expires) });

  const fr = await pool.query("SELECT * FROM friendships");
  for (const r of fr.rows) friendMap(r.user_key).set(r.friend_key, r.status);

  console.log(`Loaded ${accounts.size} accounts, ${profiles.size} profiles, ${sessions.size} sessions.`);
}

async function dbSaveAccount(key) {
  const a = accounts.get(key);
  if (!a) return;
  await pool.query(
    `INSERT INTO accounts (key, username, salt, hash, profile_id, created_at)
     VALUES ($1, $2, $3, $4, $5, $6)
     ON CONFLICT (key) DO UPDATE SET username = $2, salt = $3, hash = $4, profile_id = $5`,
    [key, a.username, a.salt, a.hash, a.profileId, a.createdAt]
  ).catch(dbWarn("Save account"));
}

async function dbSaveSession(token, s) {
  await pool.query(
    `INSERT INTO sessions (token, key, expires) VALUES ($1, $2, $3)
     ON CONFLICT (token) DO UPDATE SET expires = $3`,
    [token, s.key, s.expires]
  ).catch(dbWarn("Save session"));
}

async function dbDeleteSession(token) {
  await pool.query("DELETE FROM sessions WHERE token = $1", [token])
    .catch(dbWarn("Delete session"));
}

// Profiles change often (every kill), so they're batched and written every 2 seconds.
function markProfileDirty(id) {
  if (!id) return;
  dirtyProfiles.add(id);
  if (!flushTimer) {
    flushTimer = setTimeout(flushProfiles, 2000);
  }
}

async function flushProfiles() {
  flushTimer = null;
  const ids = [...dirtyProfiles];
  dirtyProfiles.clear();
  for (const id of ids) {
    const data = profiles.get(id);
    if (!data) continue;
    await pool.query(
      `INSERT INTO profiles (id, data) VALUES ($1, $2)
       ON CONFLICT (id) DO UPDATE SET data = $2`,
      [id, JSON.stringify(data)]
    ).catch(dbWarn("Save profile"));
  }
}

// Once an hour, remove expired sessions from memory and the database.
setInterval(() => {
  const now = Date.now();
  for (const [token, s] of sessions) {
    if (s.expires < now) sessions.delete(token);
  }
  pool.query("DELETE FROM sessions WHERE expires < $1", [now]).catch(dbWarn("Session cleanup"));
}, 60 * 60 * 1000).unref();

// ---------- friends and presence ----------

const friendships = new Map();   // account key -> Map(other key -> "friend" | "sent" | "received")
const onlineSockets = new Map(); // account key -> Set of socket ids that are logged in

function friendMap(key) {
  let m = friendships.get(key);
  if (!m) {
    m = new Map();
    friendships.set(key, m);
  }
  return m;
}

function getStatus(a, b) {
  const m = friendships.get(a);
  return m ? m.get(b) : undefined;
}

async function dbSetFriend(a, b, status) {
  await pool.query(
    `INSERT INTO friendships (user_key, friend_key, status) VALUES ($1, $2, $3)
     ON CONFLICT (user_key, friend_key) DO UPDATE SET status = $3`,
    [a, b, status]
  ).catch(dbWarn("Save friendship"));
}

async function dbClearFriend(a, b) {
  await pool.query(
    "DELETE FROM friendships WHERE (user_key = $1 AND friend_key = $2) OR (user_key = $2 AND friend_key = $1)",
    [a, b]
  ).catch(dbWarn("Delete friendship"));
}

// Sets both sides of a friendship: sa is a's view of b, sb is b's view of a.
function setPair(a, b, sa, sb) {
  friendMap(a).set(b, sa);
  dbSetFriend(a, b, sa);
  friendMap(b).set(a, sb);
  dbSetFriend(b, a, sb);
}

function clearPair(a, b) {
  friendships.get(a)?.delete(b);
  friendships.get(b)?.delete(a);
  dbClearFriend(a, b);
}

function trackOnline(socket, key) {
  untrackOnline(socket);
  socket.data.accountKey = key;
  let set = onlineSockets.get(key);
  if (!set) {
    set = new Set();
    onlineSockets.set(key, set);
  }
  set.add(socket.id);
}

function untrackOnline(socket) {
  const key = socket.data.accountKey;
  if (!key) return;
  const set = onlineSockets.get(key);
  if (set) {
    set.delete(socket.id);
    if (set.size === 0) onlineSockets.delete(key);
  }
  socket.data.accountKey = null;
}

function notifyFriend(key) {
  for (const sid of onlineSockets.get(key) || []) io.to(sid).emit("friends:update");
}

function avatarOf(key) {
  const acc = accounts.get(key);
  const p = acc && profiles.get(acc.profileId);
  return (p && p.appearance && p.appearance.avatar) || null;
}

// ---------- rate limiting ----------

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

// ---------- helpers ----------

const rooms = new Map();
const customMapRooms = new Map();
const matchQueues = new Map();   // "map::mode" -> [socket, ...] waiting for a full 1v1 or 2v2 group
const seekRooms = new Map();
const seekSocketRoom = new Map();
const seekQueues = { bedroom: [], kitchen: [] };
const seekQueued = new Map();

const app = express();
app.set("trust proxy", 1);
const server = http.createServer(app);

const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] },
  maxHttpBufferSize: 1e6,
  pingTimeout: 30000,
  pingInterval: 25000
});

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

function capacityOf(mode) {
  return mode === "1v1" ? 2 : mode === "2v2" ? 4 : MAX_PLAYERS_PER_ROOM;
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

function safeLevel(value) {
  if (!value || typeof value !== "object") return null;
  let json;
  try {
    json = JSON.stringify(value);
  } catch (err) {
    return null;
  }
  if (json.length > MAX_CUSTOM_MAP_BYTES) return null;
  const count = Array.isArray(value.objects) ? value.objects.length : 0;
  if (count > MAX_CUSTOM_MAP_OBJECTS) return null;
  return value;
}

function pickupKey(kind, id) {
  return `${kind}::${id}`;
}

function getRoom(mapName, mode = "ffa") {
  let room = rooms.get(mapName);
  if (!room) {
    room = {
      players: new Map(),
      mode,
      capacity: capacityOf(mode),
      vehicles: new Map(),
      pickups: null,
      takenPickups: new Map(),
      match: null,
      matchTimer: null,
      breakTimer: null,
      wipe: null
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
    vehicleId: null,
    shot: null,
    profileId: null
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

function safe(name, fn) {
  return (...args) => {
    try {
      fn(...args);
    } catch (err) {
      console.error(`Handler "${name}" failed:`, err);
    }
  };
}

// ---------- profiles ----------

function validProfileId(value) {
  return typeof value === "string" && /^[a-zA-Z0-9_-]{6,40}$/.test(value) ? value : null;
}

function getProfile(id) {
  let p = profiles.get(id);
  if (!p) {
    p = { kills: 0, deaths: 0, matches: 0, name: "Player", appearance: null, updatedAt: Date.now() };
    profiles.set(id, p);
    markProfileDirty(id);
  }
  return p;
}

function profileStatsFor(p) {
  const kd = p.deaths ? +(p.kills / p.deaths).toFixed(2) : p.kills;
  return { kills: p.kills, deaths: p.deaths, matches: p.matches, kd, name: p.name, appearance: p.appearance };
}

function cleanAppearance(d) {
  const HELMETS = ["visor", "full", "scout"];
  const ARMORS = ["heavy", "light", "none"];
  const visor = d.visor == null ? null : Number(d.visor);
  // Emblem is a small uploaded image (data URL). Keep it only if it's a valid image under 150 KB.
  const emblem = typeof d.emblem === "string" && d.emblem.length <= 150000 &&
    /^data:image\/(png|jpeg|webp);base64,[A-Za-z0-9+/=]+$/.test(d.emblem) ? d.emblem : null;
  return {
    color: cleanColor(d.color),
    visor: Number.isFinite(visor) ? visor >>> 0 : null,
    helmet: HELMETS.includes(d.helmet) ? d.helmet : null,
    armor: ARMORS.includes(d.armor) ? d.armor : null,
    emblem
  };
}

// ---------- accounts ----------

function hashPassword(password, salt) {
  return crypto.scryptSync(password, salt, 64).toString("hex");
}

function checkPassword(acc, password) {
  const a = Buffer.from(hashPassword(password, acc.salt), "hex");
  const b = Buffer.from(acc.hash, "hex");
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

function validUsername(value) {
  return typeof value === "string" && /^[A-Za-z0-9_]{3,16}$/.test(value);
}

function validPassword(value) {
  return typeof value === "string" && value.length >= 6 && value.length <= 100;
}

function startSession(socket, key) {
  const acc = accounts.get(key);
  const token = crypto.randomBytes(32).toString("hex");
  const s = { key, expires: Date.now() + SESSION_MS };
  sessions.set(token, s);
  dbSaveSession(token, s);

  // Once logged in, the account's profile is the only one this socket can use.
  socket.data.accountProfileId = acc.profileId;
  socket.data.accountName = acc.username;
  trackOnline(socket, key);

  socket.emit("profileStats", profileStatsFor(getProfile(acc.profileId)));
  return { ok: true, token, username: acc.username };
}

// ---------- LiteShot match and kill logic ----------

function stopRoomTimers(room) {
  clearTimeout(room.matchTimer);
  clearTimeout(room.breakTimer);
  room.matchTimer = null;
  room.breakTimer = null;
  room.match = null;
  for (const p of room.players.values()) {
    clearTimeout(p.respawnTimer);
    p.respawnTimer = null;
  }
}

function startMatch(mapName) {
  const room = rooms.get(mapName);
  if (!room || room.players.size === 0) return;

  stopRoomTimers(room);

  for (const p of room.players.values()) {
    p.kills = 0;
    p.deaths = 0;
    p.hp = MAX_HP;
    p.alive = true;
    if (p.profileId) {
      const prof = getProfile(p.profileId);
      prof.matches += 1;
      prof.updatedAt = Date.now();
      markProfileDirty(p.profileId);
    }
  }

  room.match = { endsAt: Date.now() + MATCH_MS };
  io.to(mapName).emit("matchStart", {
    msRemaining: MATCH_MS,
    mode: room.mode,
    players: room.players.size,
    capacity: room.capacity
  });

  room.matchTimer = setTimeout(() => endMatch(mapName), MATCH_MS);
}

function endMatch(mapName) {
  const room = rooms.get(mapName);
  if (!room || !room.match) return;

  room.match = null;
  clearTimeout(room.matchTimer);
  room.matchTimer = null;

  const scores = [...room.players.values()]
    .map(p => ({ id: p.id, name: p.name, kills: p.kills, deaths: p.deaths }))
    .sort((a, b) => (b.kills - a.kills) || (a.deaths - b.deaths));

  io.to(mapName).emit("matchEnd", { scores });

  room.breakTimer = setTimeout(() => {
    if (rooms.get(mapName) !== room) return;
    const canStart = room.mode === "ffa" || room.players.size >= room.capacity;
    if (canStart) {
      startMatch(mapName);
    } else {
      io.to(mapName).emit("matchWaiting", {
        mode: room.mode,
        needed: room.capacity,
        players: room.players.size
      });
    }
  }, MATCH_BREAK_MS);
}

// Records a validated kill and death, tells the clients, and schedules the respawn.
function killPlayer(mapName, room, victim, killer, weapon) {
  // Mark the player dead first, then release any mount they were using.
  // The mount itself is not damaged or deleted. Its last known position is
  // saved so another player can mount it after the rider dies.
  victim.hp = 0;
  victim.alive = false;
  victim.deaths += 1;
  if (killer && killer.id !== victim.id) killer.kills += 1;

  releaseVehicleOf(mapName, room, victim.id);

  io.to(mapName).emit("playerDown", {
    victimId: victim.id,
    victimName: victim.name,
    killerId: killer ? killer.id : null,
    killerName: killer ? killer.name : "",
    weapon
  });

  // Career stats: only server-validated kills and deaths count.
  const vProf = victim.profileId && profiles.get(victim.profileId);
  if (vProf) {
    vProf.deaths += 1;
    vProf.updatedAt = Date.now();
    markProfileDirty(victim.profileId);
    io.to(victim.id).emit("profileStats", profileStatsFor(vProf));
  }
  const kProf = killer && killer.id !== victim.id && killer.profileId && profiles.get(killer.profileId);
  if (kProf) {
    kProf.kills += 1;
    kProf.updatedAt = Date.now();
    markProfileDirty(killer.profileId);
    io.to(killer.id).emit("profileStats", profileStatsFor(kProf));
  }

  clearTimeout(victim.respawnTimer);
  victim.respawnTimer = setTimeout(() => {
    victim.respawnTimer = null;
    if (rooms.get(mapName) !== room || !room.players.has(victim.id)) return;
    victim.hp = MAX_HP;
    victim.alive = true;
    io.to(mapName).emit("playerRespawn", { id: victim.id, hp: MAX_HP });
  }, RESPAWN_MS);
}

function releaseVehicleOf(mapName, room, socketId) {
  let released = false;
  const p = room.players.get(socketId);

  for (const v of room.vehicles.values()) {
    if (v.riderId !== socketId) continue;

    // Keep the mount at the rider's last server-known position.
    // Do not alter its health or remove it from the room.
    if (p) {
      v.x = p.x;
      v.z = p.z;
      p.vehicleId = null;
    }

    v.riderId = null;
    io.to(mapName).emit("vehicleChanged", { ...v });
    released = true;
  }

  return released;
}

function wipeStart(mapName, room) {
  room.wipe = { host: null, spots: [], bots: new Map() };
}

function wipeAssignHost(mapName, room) {
  if (!room.wipe) return;
  const ids = [...room.players.keys()];
  room.wipe.host = ids.length ? ids[0] : null;
  for (const id of ids) {
    io.to(id).emit("wipeRole", { host: id === room.wipe.host });
  }
}

// ---------- 1v1 and 2v2 lobby queue ----------

// Tells each queued player where they are. Sent whenever the queue changes.
function notifyQueue(key) {
  const q = matchQueues.get(key) || [];
  q.forEach((s, i) => {
    s.emit("queued", { position: i + 1, waiting: q.length, need: capacityOf(s.data.mode) });
  });
}

// Moves a full group out of the queue into the room. Players are only put in the room
// once there are enough of them to fill it, so nobody is ever alone in a 1v1 or 2v2 room.
function fillMatchQueue(key) {
  const q = matchQueues.get(key);
  if (!q) return;

  // Drop anyone who has disconnected.
  for (let i = q.length - 1; i >= 0; i--) {
    if (!q[i].connected || !q[i].data.enterRoom) q.splice(i, 1);
  }

  const first = q[0];
  if (first) {
    const r = rooms.get(key);
    const needed = capacityOf(first.data.mode) - (r ? r.players.size : 0);
    if (needed > 0 && q.length >= needed) {
      const group = q.splice(0, needed);
      for (const s of group) {
        s.emit("matchFound", { map: s.data.baseMapName, mode: s.data.mode });
      }
      for (const s of group) s.data.enterRoom();
    }
  }

  notifyQueue(key);
}

// ---------- SEEK helpers ----------

function seekNum(value, min, max, fallback) {
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(min, Math.min(max, n));
}

function seekName(value) {
  if (typeof value !== "string") return "Hider";
  return value.replace(/[<>]/g, "").trim().slice(0, 16) || "Hider";
}

function seekMakeCode() {
  if (seekRooms.size >= MAX_SEEK_ROOMS) return null;
  for (let i = 0; i < 100; i++) {
    const code = String(Math.floor(1000 + Math.random() * 9000));
    if (!seekRooms.has(code)) return code;
  }
  return null;
}

function seekLobby(room) {
  return {
    code: room.code,
    host: room.host,
    count: room.players.size,
    max: room.max,
    map: room.map === "kitchen" ? "kitchen" : "bedroom",
    players: [...room.players.values()].map(p => ({ id: p.id, name: p.name }))
  };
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
  room.grapple = null;
  for (const p of room.players.values()) {
    p.pos = null;
    p.grappledBy = null;
  }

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

function seekEndRound(nsp, room, winner) {
  seekStopRoom(room);
  room.phase = "lobby";
  room.claimed = null;
  room.grapple = null;
  for (const p of room.players.values()) {
    p.found = false;
    p.role = "hider";
    p.grappledBy = null;
    p.pos = null;
  }
  nsp.to(room.code).emit("roundEnd", { winner });
  nsp.to(room.code).emit("lobby", seekLobby(room));
}

function seekStopRoom(room) {
  clearInterval(room.tickTimer);
  clearInterval(room.crateTimer);
  room.tickTimer = null;
  room.crateTimer = null;
}

// ---------- HTTP ----------

app.get("/", (req, res) => {
  res.status(200).send("GUNSHOT V72 multiplayer server is running.");
});

app.get("/health", (req, res) => {
  res.json({
    status: "ok",
    games: ["GUNSHOT", "SEEK"],
    onlineModes: ["ffa", "1v1", "2v2"],
    players: io.engine.clientsCount,
    rooms: rooms.size,
    seekRooms: seekRooms.size,
    hostedCustomMaps: customMapRooms.size,
    accounts: accounts.size
  });
});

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
  const queues = [...matchQueues.entries()].map(([key, q]) => ({ room: key, queued: q.length }));
  res.json({ status: "ok", activeRooms, queues });
});

// ---------- GUNSHOT sockets (default namespace) ----------

io.on("connection", (socket) => {
  const baseMapName = cleanMap(socket.handshake.query?.map);
  const mode = cleanMode(socket.handshake.query?.mode);
  const mapName = roomKeyFor(baseMapName, mode);

  // Utility sockets (login, register, resume, friends) send util=1.
  // They use only the account events and never enter a room or queue.
  const isUtil = socket.handshake.query?.util === "1";

  // 1v1 and 2v2 players wait in a lobby queue. FFA and coop enter the room straight away.
  const queued = mode === "1v1" || mode === "2v2";

  let room = null;
  let inRoom = false;

  function sendCustomMap() {
    if (!isCustom(baseMapName)) return;

    const published = customMapRooms.get(baseMapName);

    if (published) {
      socket.emit("customMapData", { roomId: baseMapName, level: published.level });
    } else {
      socket.emit("customMapMissing", { roomId: baseMapName });
    }
  }

  // Announces this player to the room and sends them the current world.
  function handleIdentity(data) {
    const r = rooms.get(mapName);
    const me = r && r.players.get(socket.id);
    if (!r || !me) return;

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

    // A logged-in socket always uses its account's profile; guests use their browser's id.
    const pid = socket.data.accountProfileId || validProfileId(d.profileId);
    if (pid) {
      me.profileId = pid;
      const prof = getProfile(pid);
      prof.name = me.name;
      prof.appearance = { ...cleanAppearance(d), avatar: (prof.appearance && prof.appearance.avatar) || null };
      prof.updatedAt = Date.now();
      markProfileDirty(pid);
      socket.emit("profileStats", profileStatsFor(prof));
    }

    if (!me.announced) {
      me.announced = true;

      const others = {};
      for (const [id, p] of r.players) {
        if (id !== socket.id) others[id] = publicPlayer(p);
      }

      socket.emit("currentPlayers", others);
      socket.to(mapName).emit("newPlayer", publicPlayer(me));
      socket.emit("vehicleStates", [...r.vehicles.values()]);

      if (r.pickups) {
        socket.emit("pickupState", r.pickups);
        for (const t of r.takenPickups.values()) {
          socket.emit("pickupTaken", { kind: t.kind, id: t.id });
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
      } else if (r.mode === "ffa" || r.players.size >= r.capacity) {
        startMatch(mapName);
      } else {
        io.to(mapName).emit("matchWaiting", {
          mode: r.mode,
          needed: r.capacity,
          players: r.players.size
        });
      }
    } else {
      io.to(mapName).emit("playerIdentity", publicPlayer(me));
    }
  }

  // Puts this socket into the room. Called straight away for FFA and coop,
  // or by the queue once a full 1v1 or 2v2 group has been found.
  function enterRoom() {
    if (inRoom) return;

    room = getRoom(mapName, mode);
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

    room.players.set(socket.id, newPlayer(socket.id, baseMapName, team));
    inRoom = true;
    if (room.wipe) wipeAssignHost(mapName, room);

    sendCustomMap();

    if (socket.data.pendingIdentity) {
      const pending = socket.data.pendingIdentity;
      socket.data.pendingIdentity = null;
      handleIdentity(pending);
    }

    // A full group with no identity yet still needs a match to start.
    if (room.mode !== "ffa" && !room.match && room.players.size >= room.capacity) {
      startMatch(mapName);
    }
  }

  // Removes this socket from the room and tidies up. Safe to call more than once.
  function leaveRoom() {
    if (!inRoom) return;
    inRoom = false;

    const r = rooms.get(mapName);
    if (!r) return;

    const me = r.players.get(socket.id);
    if (me) clearTimeout(me.respawnTimer);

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

      if (MAP_IDS.includes(baseMapName)) {
        r.pickups = null;
        r.takenPickups.clear();
        r.vehicles.clear();
      } else {
        rooms.delete(mapName);
      }
    }

    // A seat has opened up, so let the next queued players in.
    if (queued) fillMatchQueue(mapName);
  }

  function removeFromQueue() {
    const q = matchQueues.get(mapName);
    if (!q) return;
    const i = q.indexOf(socket);
    if (i >= 0) {
      q.splice(i, 1);
      notifyQueue(mapName);
    }
  }

  function ctxOf() {
    if (!inRoom) return null;
    const r = rooms.get(mapName);
    const me = r && r.players.get(socket.id);
    return r && me ? { room: r, me } : null;
  }

  if (!isUtil) {
    socket.data.enterRoom = enterRoom;
    socket.data.baseMapName = baseMapName;
    socket.data.mode = mode;

    if (!queued) {
      const existing = rooms.get(mapName);

      if (existing && existing.players.size >= capacityOf(mode)) {
        socket.emit("serverFull", { map: baseMapName, mode });
        socket.disconnect(true);
        return;
      }

      if (!existing && rooms.size >= MAX_GUNSHOT_ROOMS) {
        socket.emit("serverFull", { map: baseMapName, mode });
        socket.disconnect(true);
        return;
      }

      enterRoom();
    }
  }

  // ---- accounts ----

  socket.on("register", safe("register", (data, ack) => {
    if (typeof ack !== "function") return;
    if (!takeTokens(socket, "auth", 0.2, 3)) return ack({ ok: false, error: "Slow down." });
    const d = obj(data);

    if (!validUsername(d.username)) return ack({ ok: false, error: "Username: 3-16 letters, numbers or _." });
    if (!validPassword(d.password)) return ack({ ok: false, error: "Password: 6-100 characters." });

    const key = d.username.toLowerCase();
    if (accounts.has(key)) return ack({ ok: false, error: "That username is taken." });

    // Keep the guest's career stats if this browser had a profile that no account owns yet.
    const guest = validProfileId(d.guestProfileId);
    const owned = guest && [...accounts.values()].some(a => a.profileId === guest);
    const profileId = guest && !owned ? guest : "a" + crypto.randomBytes(8).toString("hex");

    const salt = crypto.randomBytes(16).toString("hex");
    accounts.set(key, {
      username: d.username,
      salt,
      hash: hashPassword(d.password, salt),
      profileId,
      createdAt: Date.now()
    });
    dbSaveAccount(key);

    ack(startSession(socket, key));
  }));

  socket.on("login", safe("login", (data, ack) => {
    if (typeof ack !== "function") return;
    if (!takeTokens(socket, "auth", 0.2, 3)) return ack({ ok: false, error: "Slow down." });
    const d = obj(data);
    const key = String(d.username || "").toLowerCase();
    const acc = accounts.get(key);

    if (!acc || typeof d.password !== "string" || !checkPassword(acc, d.password)) {
      return ack({ ok: false, error: "Wrong username or password." });
    }
    ack(startSession(socket, key));
  }));

  socket.on("resume", safe("resume", (data, ack) => {
    if (typeof ack !== "function") return;
    if (!takeTokens(socket, "auth", 0.5, 5)) return ack({ ok: false });
    const token = String(obj(data).token || "");
    const s = sessions.get(token);
    if (!s || s.expires < Date.now() || !accounts.has(s.key)) return ack({ ok: false });
    ack(startSession(socket, s.key));
  }));

  socket.on("logout", safe("logout", (data) => {
    const token = String(obj(data).token || "");
    sessions.delete(token);
    dbDeleteSession(token);
    socket.data.accountProfileId = null;
    socket.data.accountName = null;
    untrackOnline(socket);
  }));

  function accountKeyOrError(ack) {
    if (socket.data.accountKey) return socket.data.accountKey;
    ack({ ok: false, error: "Log in first." });
    return null;
  }

  socket.on("friends:list", safe("friends:list", (data, ack) => {
    if (typeof ack !== "function") return;
    const key = accountKeyOrError(ack);
    if (!key) return;

    const friends = [];
    const requests = [];
    for (const [other, status] of friendMap(key)) {
      const acc = accounts.get(other);
      if (!acc) continue;
      if (status === "friend") {
        friends.push({ username: acc.username, avatar: avatarOf(other), online: onlineSockets.has(other) });
      } else if (status === "received") {
        requests.push({ username: acc.username, avatar: avatarOf(other) });
      }
    }
    friends.sort((a, b) => a.username.localeCompare(b.username));
    ack({ ok: true, friends, requests });
  }));

  socket.on("friends:request", safe("friends:request", (data, ack) => {
    if (typeof ack !== "function") return;
    if (!takeTokens(socket, "friendReq", 0.5, 3)) return ack({ ok: false, error: "Slow down." });
    const key = accountKeyOrError(ack);
    if (!key) return;

    const other = String(obj(data).username || "").toLowerCase();
    if (!accounts.has(other)) return ack({ ok: false, error: "No player with that name." });
    if (other === key) return ack({ ok: false, error: "That's you." });

    const status = getStatus(key, other);
    if (status === "friend") return ack({ ok: false, error: "You're already friends." });
    if (status === "sent") return ack({ ok: false, error: "Request already sent." });
    if (status === "received") {
      setPair(key, other, "friend", "friend");
      notifyFriend(other);
      return ack({ ok: true, message: "Friend request accepted." });
    }

    setPair(key, other, "sent", "received");
    notifyFriend(other);
    ack({ ok: true, message: "Request sent." });
  }));

  socket.on("friends:respond", safe("friends:respond", (data, ack) => {
    if (typeof ack !== "function") return;
    const key = accountKeyOrError(ack);
    if (!key) return;

    const other = String(obj(data).username || "").toLowerCase();
    if (getStatus(key, other) !== "received") return ack({ ok: false, error: "No request from that player." });

    if (obj(data).accept) setPair(key, other, "friend", "friend");
    else clearPair(key, other);

    notifyFriend(other);
    ack({ ok: true });
  }));

  socket.on("friends:remove", safe("friends:remove", (data, ack) => {
    if (typeof ack !== "function") return;
    const key = accountKeyOrError(ack);
    if (!key) return;

    const other = String(obj(data).username || "").toLowerCase();
    if (!getStatus(key, other)) return ack({ ok: false, error: "Not on your friends list." });

    clearPair(key, other);
    notifyFriend(other);
    ack({ ok: true });
  }));

  socket.on("profile:avatar", safe("profile:avatar", (data, ack) => {
    if (typeof ack !== "function") return;
    if (!socket.data.accountProfileId) return ack({ ok: false, error: "Log in to choose a picture." });

    // Accept only a small base64 JPEG, PNG or WebP. The client sends 128x128 JPEGs.
    const image = String(obj(data).image || "");
    if (image.length > 150000 || !/^data:image\/(jpeg|png|webp);base64,[A-Za-z0-9+/=]+$/.test(image)) {
      return ack({ ok: false, error: "Picture must be a JPEG, PNG or WebP under 100 KB." });
    }

    const prof = getProfile(socket.data.accountProfileId);
    prof.appearance = { ...(prof.appearance || cleanAppearance({})), avatar: image };
    prof.updatedAt = Date.now();
    markProfileDirty(socket.data.accountProfileId);
    socket.emit("profileStats", profileStatsFor(prof));
    ack({ ok: true });
  }));

  // ---- queue, lobby and identity ----

  // The client asks for a 1v1 or 2v2 match. The player waits in the queue until a full group is ready.
  socket.on("findMatch", safe("findMatch", () => {
    if (isUtil || !queued || inRoom) return;
    if (!takeTokens(socket, "findMatch", 0.5, 2)) return;

    let q = matchQueues.get(mapName);
    if (!q) {
      q = [];
      matchQueues.set(mapName, q);
    }
    if (!q.includes(socket)) q.push(socket);
    fillMatchQueue(mapName);
  }));

  socket.on("setIdentity", safe("setIdentity", (data) => {
    if (isUtil) return;
    if (!takeTokens(socket, "identity", 1, 5)) return;

    // Still waiting in the queue: keep the identity and apply it when the player enters the room.
    if (!inRoom) {
      socket.data.pendingIdentity = obj(data);
      return;
    }
    handleIdentity(data);
  }));

  socket.on("playerMovement", safe("playerMovement", (data) => {
    const ctx = ctxOf();
    if (!ctx) return;
    if (!takeTokens(socket, "move", 40, 80)) return;

    const d = obj(data);
    const { me } = ctx;

    const x = num(d.x);
    const y = num(d.y);
    const z = num(d.z);
    const now = Date.now();

    if (me.movedAt) {
      const dt = Math.min(2, (now - me.movedAt) / 1000) + 0.25;
      const maxFlat = (me.vehicleId ? MAX_VEHICLE_SPEED : MAX_FOOT_SPEED) * dt;
      const maxVert = MAX_VERTICAL_SPEED * dt;
      const tooFast =
        Math.hypot(x - me.x, z - me.z) > maxFlat ||
        Math.abs(y - me.y) > maxVert;

      if (tooFast) {
        if (me.moveViolations < MOVE_VIOLATIONS_BEFORE_RESYNC) {
          me.moveViolations += 1;
          return;
        }
        me.moveViolations = 0;
      } else {
        me.moveViolations = 0;
      }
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
    const ctx = ctxOf();
    if (!ctx) return;
    if (!takeTokens(socket, "hit", 25, 40)) return;

    const d = obj(data);
    const { room: r, me } = ctx;

    const target = r.players.get(String(d.targetId));

    const isBotHit = String(d.weapon) === "Bot" && r.mode === "coop" && !!r.wipe && r.wipe.host === socket.id;
    if (!target || (target.id === me.id && !isBotHit) || !target.alive || !me.alive) return;
    if (isBotHit && !takeTokens(socket, "botHit", 30, 60)) return;

    if (r.mode !== "ffa" && r.mode !== "coop" && target.team === me.team) return;

    const weapon = String(d.weapon || "Unknown").slice(0, 20);
    const cap = WEAPON_MAX_DAMAGE[weapon];
    if (cap === undefined) return;

    const damage = Math.max(0, num(d.damage));
    if (damage <= 0 || damage > Math.ceil(cap * HEADSHOT_MULT)) return;

    if (!isBotHit) {
      const now = Date.now();
      const fireMs = WEAPON_FIRE_MS[weapon] || 0;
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

    io.to(mapName).emit("playerHealth", { id: target.id, hp: target.hp });
    io.to(target.id).emit("playerHit", { damage, attackerId: me.id, weapon });

    if (target.hp <= 0) {
      killPlayer(mapName, r, target, me, weapon);
    }
  }));

  // The client reports its own death, but the server works out deaths from hits.
  // That event is ignored on purpose so clients cannot inflate their KD.

  socket.on("restartMatch", safe("restartMatch", () => {
    if (!ctxOf()) return;
    if (!takeTokens(socket, "restart", 0.2, 1)) return;
    startMatch(mapName);
  }));

  socket.on("chat", safe("chat", (data) => {
    const ctx = ctxOf();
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
    const ctx = ctxOf();
    if (!ctx || ctx.room.pickups || !Array.isArray(spots)) return;

    ctx.room.pickups = spots
      .filter((s) => s && typeof s === "object")
      .slice(0, MAX_PICKUP_SPOTS);

    ctx.room.takenPickups.clear();
    io.to(mapName).emit("pickupState", ctx.room.pickups);
  }));

  socket.on("pickupTaken", safe("pickupTaken", (data) => {
    const ctx = ctxOf();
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

    r.takenPickups.set(key, { kind: d.kind, id: d.id });
    socket.to(mapName).emit("pickupTaken", { kind: d.kind, id: d.id });

    setTimeout(() => {
      if (rooms.get(mapName) !== r) return;
      r.takenPickups.delete(key);
      io.to(mapName).emit("pickupRespawn", { kind: d.kind, id: d.id });
    }, PICKUP_RESPAWN_MS);
  }));

  socket.on("mountVehicle", safe("mountVehicle", (data) => {
    const ctx = ctxOf();
    if (!ctx) return;
    if (!takeTokens(socket, "mount", 2, 5)) return;

    const { room: r, me } = ctx;
    const rawId = obj(data).id;
    if (rawId == null) return;

    const key = String(rawId);
    let v = r.vehicles.get(key);

    if (!v) {
      v = { id: rawId, riderId: null, x: 0, z: 0 };
      r.vehicles.set(key, v);
    }

    if (!me.alive) {
      socket.emit("mountDenied", { id: rawId });
      return;
    }

    if (v.riderId && v.riderId !== socket.id) {
      socket.emit("mountDenied", { id: rawId });
      return;
    }

    // A player may only occupy one mount at a time.
    releaseVehicleOf(mapName, r, socket.id);

    v.riderId = socket.id;
    v.x = me.x;
    v.z = me.z;
    me.vehicleId = key;

    io.to(mapName).emit("vehicleChanged", { ...v });
  }));

  socket.on("dismountVehicle", safe("dismountVehicle", (data) => {
    const ctx = ctxOf();
    if (!ctx) return;
    if (!takeTokens(socket, "mount", 2, 5)) return;

    const { room: r } = ctx;
    const d = obj(data);

    const v = r.vehicles.get(String(d.id));
    if (!v || v.riderId !== socket.id) return;

    v.riderId = null;
    v.x = num(d.x, ctx.me.x);
    v.z = num(d.z, ctx.me.z);

    ctx.me.vehicleId = null;
    io.to(mapName).emit("vehicleChanged", { ...v });
  }));

  socket.on("wipeSpots", safe("wipeSpots", (spots) => {
    const ctx = ctxOf();
    if (!ctx || !ctx.room.wipe || ctx.room.wipe.host !== socket.id || !Array.isArray(spots)) return;
    ctx.room.wipe.spots = spots.slice(0, 60)
      .map(p => ({ x: num(p && p.x), z: num(p && p.z), y: num(p && p.y) }));
  }));

  socket.on("wipeHp", safe("wipeHp", (data) => {
    const ctx = ctxOf();
    if (!takeTokens(socket, "wipeHp", 20, 40)) return;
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
    const ctx = ctxOf();
    if (!takeTokens(socket, "wipePos", 12, 24)) return;
    if (!ctx || !ctx.room.wipe || ctx.room.wipe.host !== socket.id || !Array.isArray(arr)) return;
    socket.volatile.to(mapName).emit("wipePos", arr.slice(0, 40).map(p => ({
      id: String(p && p.id), x: num(p && p.x), y: num(p && p.y), z: num(p && p.z), r: num(p && p.r)
    })));
  }));

  socket.on("disconnect", () => {
    try {
      if (!isUtil) {
        removeFromQueue();
        leaveRoom();

        if (isCustom(baseMapName)) {
          const published = customMapRooms.get(baseMapName);

          if (published && published.hostSocketId === socket.id) {
            customMapRooms.delete(baseMapName);
            socket.to(mapName).emit("customMapMissing", { roomId: baseMapName });
          }
        }

        console.log("Player disconnected:", socket.id, "from", baseMapName, mode);
      }
    } catch (err) {
      console.error("Disconnect cleanup failed:", err);
    }
  });

  // The socket.disconnect() listener for account presence stays separate, so it runs even for util sockets.
  socket.on("disconnect", () => untrackOnline(socket));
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
      max: Math.floor(seekNum(d.maxPlayers, 2, SEEK_MAX_PLAYERS, 5)),
      map: d.map === "kitchen" ? "kitchen" : "bedroom",
      players: new Map(),
      phase: "lobby",
      grapple: null,
      blindT: SEEK_BLIND_TIME,
      timeLeft: SEEK_HUNT_TIME,
      tickTimer: null,
      crateTimer: null,
      claimed: null
    };

    seekRooms.set(code, room);
    room.players.set(socket.id, { id: socket.id, name: seekName(d.name), role: "hider", found: false, pos: null, grappledBy: null });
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

    room.players.set(socket.id, { id: socket.id, name: seekName(d.name), role: "hider", found: false, pos: null, grappledBy: null });
    seekSocketRoom.set(socket.id, code);
    socket.join(code);

    ack && ack({ ok: true, code, isHost: room.host === socket.id, count: room.players.size, max: room.max });
    seekNsp.to(code).emit("lobby", seekLobby(room));
  });

  socket.on("setMap", (data, ack) => {
    const room = seekRooms.get(seekSocketRoom.get(socket.id));
    if (!room || room.host !== socket.id) return ack && ack({ ok: false, error: "Only the host can change the map." });
    if (room.phase !== "lobby") return ack && ack({ ok: false, error: "The match has already started." });
    const map = data && data.map === "kitchen" ? "kitchen" : data && data.map === "bedroom" ? "bedroom" : null;
    if (!map) return ack && ack({ ok: false, error: "Invalid map." });
    room.map = map;
    seekNsp.to(room.code).emit("lobby", seekLobby(room));
    if (ack) ack({ ok: true, map });
  });

  socket.on("start", (data, ack) => {
    const room = seekRooms.get(seekSocketRoom.get(socket.id));

    if (!room || room.host !== socket.id) return ack && ack({ ok: false, error: "Only the host can start." });
    if (room.phase !== "lobby") return ack && ack({ ok: false, error: "Already running." });
    if (room.players.size < SEEK_MIN_PLAYERS) return ack && ack({ ok: false, error: "Need at least 2 players." });

    seekStartRound(seekNsp, room);
    ack && ack({ ok: true });
  });

  socket.on("state", (s) => {
    if (!takeTokens(socket, "seekState", 25, 50)) return;
    const code = seekSocketRoom.get(socket.id);
    if (!code || !s) return;

    const room = seekRooms.get(code);
    const me = room && room.players.get(socket.id);
    if (!room || !me || !["blind", "hunt"].includes(room.phase) || me.found || me.grappledBy) return;
    const x = seekNum(s.x, -5, 65, 5);
    const z = seekNum(s.z, -5, 53, 5);
    me.pos = { x, z };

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

  socket.on("grappleRequest", (d, ack) => {
    if (!takeTokens(socket, "seekCatch", 5, 8)) return ack && ack({ ok: false, error: "Slow down." });
    const code = seekSocketRoom.get(socket.id);
    const room = seekRooms.get(code);
    if (!room || room.phase !== "hunt" || room.grapple) return ack && ack({ ok: false, error: "Grapple unavailable." });

    const seeker = room.players.get(socket.id);
    const target = room.players.get(String(d && d.targetId));
    if (!seeker || seeker.role !== "seeker" || seeker.found || !seeker.pos) {
      return ack && ack({ ok: false, error: "Only the seeker can grapple." });
    }
    if (!target || target.role !== "hider" || target.found || target.grappledBy || !target.pos) {
      return ack && ack({ ok: false, error: "Target is no longer available." });
    }

    const dist = Math.hypot(seeker.pos.x - target.pos.x, seeker.pos.z - target.pos.z);
    if (dist > SEEK_GRAPPLE_RANGE) return ack && ack({ ok: false, error: "Target is too far away." });

    room.grapple = { seekerId: socket.id, targetId: target.id, lastMoveAt: Date.now() };
    target.grappledBy = socket.id;
    seekNsp.to(code).emit("grappleStart", { seekerId: socket.id, targetId: target.id });
    if (ack) ack({ ok: true });
  });

  socket.on("grappleMove", (d) => {
    if (!takeTokens(socket, "seekGrappleMove", 20, 30)) return;
    const code = seekSocketRoom.get(socket.id);
    const room = seekRooms.get(code);
    const grapple = room && room.grapple;
    if (!room || room.phase !== "hunt" || !grapple || grapple.seekerId !== socket.id) return;

    const seeker = room.players.get(grapple.seekerId);
    const target = room.players.get(grapple.targetId);
    if (!seeker || !target || target.found || !seeker.pos || !target.pos) return;

    const dx = seeker.pos.x - target.pos.x;
    const dz = seeker.pos.z - target.pos.z;
    const distance = Math.hypot(dx, dz);
    if (distance <= SEEK_DRAG_CAPTURE_RANGE) {
      target.found = true;
      target.grappledBy = null;
      room.grapple = null;
      seekNsp.to(code).emit("caught", { id: target.id });
      if (seekAliveHiders(room) === 0) seekEndRound(seekNsp, room, "seeker");
      return;
    }

    const now = Date.now();
    const elapsed = Math.max(0.025, Math.min(0.12, (now - grapple.lastMoveAt) / 1000));
    grapple.lastMoveAt = now;
    const step = Math.min(distance, SEEK_DRAG_SPEED * elapsed);
    target.pos = {
      x: target.pos.x + dx / distance * step,
      z: target.pos.z + dz / distance * step
    };

    seekNsp.to(code).emit("grappleMove", {
      targetId: target.id,
      x: target.pos.x,
      z: target.pos.z
    });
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
    players: new Map(), phase: "lobby", grapple: null,
    blindT: SEEK_BLIND_TIME, timeLeft: SEEK_HUNT_TIME,
    tickTimer: null, crateTimer: null, claimed: null
  };
  seekRooms.set(code, room);

  for (const entry of group) {
    seekQueued.delete(entry.id);
    const sock = seekNsp.sockets.get(entry.id);
    room.players.set(entry.id, { id: entry.id, name: entry.name, role: "hider", found: false, pos: null, grappledBy: null });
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

  const leaving = room.players.get(socket.id);
  if (room.grapple && (room.grapple.seekerId === socket.id || room.grapple.targetId === socket.id)) {
    const otherId = room.grapple.seekerId === socket.id ? room.grapple.targetId : room.grapple.seekerId;
    const other = room.players.get(otherId);
    if (other) other.grappledBy = null;
    seekNsp.to(code).emit("grappleCancel", { seekerId: room.grapple.seekerId, targetId: room.grapple.targetId });
    room.grapple = null;
  }
  if (leaving) leaving.grappledBy = null;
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

async function start() {
  try {
    await initDb();
  } catch (err) {
    console.error("Database setup failed. Check DATABASE_URL:", err.message);
    process.exit(1);
  }

  server.listen(PORT, "0.0.0.0", () => {
    console.log(`GUNSHOT V72 server listening on port ${PORT}`);
  });
}

async function shutdown(signal) {
  console.log(`${signal} received, shutting down`);

  for (const room of rooms.values()) stopRoomTimers(room);
  for (const room of seekRooms.values()) seekStopRoom(room);

  if (flushTimer) clearTimeout(flushTimer);
  await flushProfiles().catch(dbWarn("Final profile save"));
  await pool.end().catch(() => {});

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

process.on("uncaughtException", (err) => {
  console.error("Uncaught exception, exiting:", err);
  process.exit(1);
});

start();
