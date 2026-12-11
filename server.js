// Server Puncak Kasta: membagikan halaman web gim, dan meneruskan pesan antar-pemain.
// Tidak butuh pustaka tambahan. Jalankan: node server.js
//
// Server tidak menghitung jalannya permainan. Salah satu pemain menjadi "tuan rumah":
// komputernya menggerakkan bot dan monster. Jika ia keluar atau pindah tab, server
// langsung menunjuk pemain lain.

"use strict";
const http = require("http");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");

const PORT = Number(process.env.PORT) || 8080;
const FOLDER = path.join(__dirname, "publik");
// Pemain di satu ruang. Ruang baru dibuat sendiri jika semuanya penuh.
const ROOM_SIZE = Number(process.env.ISI_RUANG) || 20;
const MAX_ROOMS = 20;
const TICK_MS = 80;
// Tuan rumah yang diam selama ini diganti.
const HOST_SILENT_MS = 2000;
// Pemain yang diam selama ini (tab tertutup atau tersembunyi) dianggap pergi sampai kembali.
const IDLE_MS = 4000;
const MAX_MESSAGE = 64 * 1024;
const MAX_PER_SECOND = 150;

const rooms = [];
let nextId = 1;

// --- Halaman web ---

const TYPES = {
  ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".wasm": "application/wasm",
  ".pck": "application/octet-stream", ".png": "image/png", ".svg": "image/svg+xml", ".ico": "image/x-icon",
};

const web = http.createServer((request, response) => {
  if (request.method !== "GET" && request.method !== "HEAD") {
    response.writeHead(405).end();
    return;
  }
  let name;
  try {
    name = decodeURIComponent(request.url.split("?")[0]);
  } catch {
    response.writeHead(400).end();
    return;
  }
  if (name === "/status") {
    const people = rooms.reduce((sum, room) => sum + room.players.size, 0);
    response.writeHead(200, { "Content-Type": "application/json" });
    response.end(JSON.stringify({ ruang: rooms.length, pemain: people }));
    return;
  }
  if (name.endsWith("/")) name += "index.html";
  const file = path.join(FOLDER, path.normalize(name));
  if (!file.startsWith(FOLDER + path.sep)) {
    response.writeHead(403).end();
    return;
  }
  sendFile(file, request, response);
});

// Tanda isi file. Dihitung dari isinya, bukan tanggalnya, jadi pemain tidak mengunduh ulang
// file yang sama setelah server dinyalakan lagi.
const tags = new Map();
function tagOf(file, info) {
  const known = tags.get(file);
  if (known && known.time === info.mtimeMs && known.size === info.size) return known.tag;
  const tag = `"${crypto.createHash("sha1").update(fs.readFileSync(file)).digest("hex")}"`;
  tags.set(file, { time: info.mtimeMs, size: info.size, tag });
  return tag;
}

// File besar disimpan dalam bentuk .gz supaya cepat diunduh pemain.
function sendFile(file, request, response) {
  const gzip = fs.existsSync(file + ".gz");
  const source = gzip ? file + ".gz" : file;
  fs.stat(source, (error, info) => {
    if (error || !info.isFile()) {
      response.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
      response.end("Tidak ditemukan");
      return;
    }
    // Browser selalu bertanya dulu, jadi versi baru langsung terpakai setelah diunggah.
    const tag = tagOf(source, info);
    const headers = {
      "Content-Type": TYPES[path.extname(file)] || "application/octet-stream",
      "Cache-Control": "no-cache", ETag: tag,
    };
    if (request.headers["if-none-match"] === tag) {
      response.writeHead(304, headers).end();
      return;
    }
    if (gzip) headers["Content-Encoding"] = "gzip";
    headers["Content-Length"] = info.size;
    response.writeHead(200, headers);
    if (request.method === "HEAD") {
      response.end();
      return;
    }
    fs.createReadStream(source).on("error", () => response.destroy()).pipe(response);
  });
}

// --- WebSocket ---

web.on("upgrade", (request, socket) => {
  const key = request.headers["sec-websocket-key"];
  if (!key || !request.url.split("?")[0].endsWith("/ws")) {
    socket.destroy();
    return;
  }
  const accept = crypto.createHash("sha1")
    .update(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest("base64");
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
    `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );
  socket.setNoDelay(true);
  new Client(socket);
});

function frame(opcode, body) {
  let head;
  if (body.length < 126) {
    head = Buffer.from([0x80 | opcode, body.length]);
  } else if (body.length < 65536) {
    head = Buffer.alloc(4);
    head[0] = 0x80 | opcode;
    head[1] = 126;
    head.writeUInt16BE(body.length, 2);
  } else {
    head = Buffer.alloc(10);
    head[0] = 0x80 | opcode;
    head[1] = 127;
    head.writeBigUInt64BE(BigInt(body.length), 2);
  }
  return Buffer.concat([head, body]);
}

class Client {
  constructor(socket) {
    this.socket = socket;
    this.buffer = Buffer.alloc(0);
    this.parts = [];
    this.id = 0;
    this.name = "";
    this.room = null;
    this.state = null;
    this.idle = false;
    this.lastMessage = Date.now();
    this.lastData = Date.now();
    this.count = 0;
    this.closed = false;
    socket.on("data", (data) => this.receive(data));
    socket.on("close", () => this.close());
    socket.on("error", () => this.close());
  }

  receive(data) {
    this.lastData = Date.now();
    this.buffer = this.buffer.length ? Buffer.concat([this.buffer, data]) : data;
    while (!this.closed && this.readFrame()) { /* satu bingkai tiap putaran */ }
  }

  // Mengembalikan true jika satu bingkai lengkap sudah dibaca.
  readFrame() {
    const buffer = this.buffer;
    if (buffer.length < 2) return false;
    const last = (buffer[0] & 0x80) !== 0;
    const opcode = buffer[0] & 0x0f;
    const masked = (buffer[1] & 0x80) !== 0;
    let size = buffer[1] & 0x7f;
    let at = 2;
    if (size === 126) {
      if (buffer.length < 4) return false;
      size = buffer.readUInt16BE(2);
      at = 4;
    } else if (size === 127) {
      if (buffer.length < 10) return false;
      size = Number(buffer.readBigUInt64BE(2));
      at = 10;
    }
    if (!masked || size > MAX_MESSAGE) {
      this.close();
      return false;
    }
    if (buffer.length < at + 4 + size) return false;
    const mask = buffer.subarray(at, at + 4);
    const body = Buffer.from(buffer.subarray(at + 4, at + 4 + size));
    for (let i = 0; i < size; i++) body[i] ^= mask[i & 3];
    this.buffer = buffer.subarray(at + 4 + size);

    if (opcode === 8) {
      this.close();
    } else if (opcode === 9) {
      this.write(10, body);
    } else if (opcode === 0 || opcode === 1 || opcode === 2) {
      this.parts.push(body);
      if (this.parts.reduce((sum, part) => sum + part.length, 0) > MAX_MESSAGE) {
        this.close();
      } else if (last) {
        const text = Buffer.concat(this.parts).toString("utf8");
        this.parts = [];
        this.handle(text);
      }
    }
    return true;
  }

  write(opcode, body) {
    // Sambungan yang macet diputus, supaya pesannya tidak menumpuk di memori.
    if (this.closed) return;
    if (this.socket.writableLength > 2 * 1024 * 1024) this.close();
    else this.socket.write(frame(opcode, body));
  }

  send(message) {
    this.write(1, Buffer.from(JSON.stringify(message)));
  }

  handle(text) {
    if (++this.count > MAX_PER_SECOND) {
      this.close();
      return;
    }
    let message;
    try {
      message = JSON.parse(text);
    } catch {
      return;
    }
    if (message === null || typeof message !== "object") return;
    this.lastMessage = Date.now();
    if (!this.room) {
      if (message.t === "masuk") this.join(message);
      return;
    }
    if (this.idle) this.wake();
    const room = this.room;
    if (message.t === "s" && Array.isArray(message.d)) {
      this.state = message.d;
    } else if (message.t === "b" && room.host === this.id) {
      room.world = message.d;
    } else if (message.t === "e" && message.d && typeof message.d === "object") {
      const event = { t: "e", dari: this.id, d: message.d };
      if (message.ke) {
        const target = room.players.get(message.ke);
        if (target && !target.idle) target.send(event);
      } else {
        room.broadcast(event, this);
      }
    }
  }

  join(message) {
    let room = rooms.find((one) => one.players.size < ROOM_SIZE && one.version === message.versi);
    if (!room) {
      if (rooms.length >= MAX_ROOMS) {
        this.send({ t: "penuh" });
        return;
      }
      room = new Room(message.versi);
      rooms.push(room);
    }
    this.id = "p" + nextId++;
    this.name = cleanName(message.nama);
    this.room = room;
    room.players.set(this.id, this);
    this.greet();
  }

  greet() {
    const room = this.room;
    if (!room.host) room.host = this.id;
    const people = {};
    for (const other of room.players.values()) {
      if (other !== this && !other.idle) people[other.id] = other.name;
    }
    this.send({ t: "halo", id: this.id, tuan: room.host, pemain: people });
    room.broadcast({ t: "masuk", id: this.id, nama: this.name }, this);
  }

  // Tabnya dibuka lagi: kenalkan ulang seperti pemain baru.
  wake() {
    this.idle = false;
    this.greet();
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this.socket.destroy();
    const room = this.room;
    if (!room) return;
    room.players.delete(this.id);
    if (!this.idle) room.broadcast({ t: "keluar", id: this.id });
    if (room.players.size === 0) rooms.splice(rooms.indexOf(room), 1);
    else if (room.host === this.id) room.pickHost();
  }
}

function cleanName(name) {
  const clean = String(name || "").replace(/[\p{C}<>[\]]/gu, "").replace(/\s+/g, " ").trim();
  return [...clean].slice(0, 14).join("") || "Pemain";
}

// --- Ruang bermain ---

class Room {
  constructor(version) {
    this.version = version;
    this.players = new Map();
    this.host = "";
    this.world = null;
  }

  broadcast(message, except) {
    const data = Buffer.from(JSON.stringify(message));
    for (const player of this.players.values()) {
      if (player !== except && !player.idle) player.write(1, data);
    }
  }

  // Menunjuk pemain yang paling lama di ruang ini dan masih aktif.
  pickHost() {
    const now = Date.now();
    const old = this.host;
    let next = null;
    for (const player of this.players.values()) {
      if (player.id !== old && !player.idle && now - player.lastMessage < 1000) {
        next = player;
        break;
      }
    }
    if (next) {
      this.host = next.id;
      this.world = null;
      this.broadcast({ t: "tuan", id: next.id });
    } else if (!this.players.has(old) || this.players.get(old).idle) {
      // Tidak ada yang aktif. Yang pertama kembali menjadi tuan rumah.
      this.host = "";
    }
  }

  tick(now) {
    for (const player of this.players.values()) {
      if (!player.idle && now - player.lastMessage > IDLE_MS) {
        player.idle = true;
        player.state = null;
        this.broadcast({ t: "keluar", id: player.id });
      }
    }
    const host = this.players.get(this.host);
    if (!host || host.idle || now - host.lastMessage > HOST_SILENT_MS) this.pickHost();

    const states = {};
    for (const player of this.players.values()) {
      if (player.state && !player.idle) states[player.id] = player.state;
      player.state = null;
    }
    const world = this.world;
    this.world = null;
    // Yang bermain sendirian tidak perlu dikirimi apa-apa. Ini menghemat kuota data hosting.
    const awake = [...this.players.values()].filter((player) => !player.idle);
    if (awake.length < 2) return;
    // Tuan rumah sudah punya keadaan bot dan monster, karena ia sendiri yang menghitungnya.
    const boss = this.players.get(this.host);
    if (Object.keys(states).length > 0 && boss && !boss.idle) boss.send({ t: "s", p: states });
    if (Object.keys(states).length > 0 || world) {
      this.broadcast(world ? { t: "s", p: states, b: world } : { t: "s", p: states }, boss);
    }
  }
}

setInterval(() => {
  const now = Date.now();
  for (const room of [...rooms]) room.tick(now);
}, TICK_MS);

setInterval(() => {
  for (const room of rooms) for (const player of room.players.values()) player.count = 0;
}, 1000);

// Sambungan mati tanpa pamit ketahuan dari ping yang tidak dijawab.
setInterval(() => {
  const now = Date.now();
  for (const room of [...rooms]) {
    for (const player of [...room.players.values()]) {
      if (now - player.lastData > 70000) player.close();
      else player.write(9, Buffer.alloc(0));
    }
  }
}, 25000);

web.listen(PORT, () => console.log(`Puncak Kasta siap di http://localhost:${PORT}`));
