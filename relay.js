// Pelayan relay Bio-Stesen.
// Hos cipta bilik (dapat kod 6 huruf), rakan sertai dengan kod. Pelayan hanya hantar
// paket antara pemain; logik permainan berjalan pada komputer hos.
//
// Mesej kawalan (teks JSON):
//   klien -> pelayan : {"t":"create","name":"Ali"}  |  {"t":"join","code":"ABC123","name":"Abu"}
//                      {"t":"lock"} (hos: kunci bilik bila permainan mula)  |  {"t":"kick","id":5}
//   pelayan -> klien : {"t":"created","code","id":1} | {"t":"joined","code","id","peers":[...]}
//                      {"t":"peer_connected","id"} | {"t":"peer_disconnected","id"}
//                      {"t":"error","msg"} | {"t":"room_closed"}
// Paket permainan (binari):
//   klien -> pelayan : [int32 sasaran][data]   sasaran >0 seorang, 0 semua, <0 semua kecuali -sasaran
//   pelayan -> klien : [int32 pengirim][data]

const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = parseInt(process.env.MAX_PLAYERS || "15", 10);
const CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const MAX_MSG = 4 * 1024 * 1024;

const rooms = new Map(); // code -> {code, host, peers: Map<id, ws>, nextId, locked}

function makeCode() {
  for (;;) {
    let c = "";
    for (let i = 0; i < 6; i++) c += CODE_CHARS[Math.floor(Math.random() * CODE_CHARS.length)];
    if (!rooms.has(c)) return c;
  }
}

function send(ws, obj) {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(obj));
}

function leave(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  room.peers.delete(ws.peerId);
  if (ws.peerId === 1) {
    // hos keluar: tutup bilik
    for (const p of room.peers.values()) {
      send(p, { t: "room_closed" });
      p.room = null;
      p.close(1000, "room closed");
    }
    rooms.delete(room.code);
    log(`bilik ${room.code} ditutup`);
  } else {
    for (const p of room.peers.values()) send(p, { t: "peer_disconnected", id: ws.peerId });
    log(`bilik ${room.code}: pemain ${ws.peerId} keluar (${room.peers.size} tinggal)`);
  }
}

function log(msg) {
  console.log(new Date().toISOString(), msg);
}

// ---------------------------------------------------------------- permainan web
// Jika folder "web" (hasil eksport Godot) ada di sebelah fail ini, pelayan juga menghidangkan
// permainan itu: buka https://<nama>.onrender.com untuk main terus dalam pelayar.
// Fail besar disimpan termampat (.gz) supaya muat dimuat naik ke GitHub (had 25 MB).
const WEB_DIR = path.join(__dirname, "web");
const MIME = {
  ".html": "text/html; charset=utf-8", ".js": "application/javascript", ".wasm": "application/wasm",
  ".pck": "application/octet-stream", ".png": "image/png", ".ico": "image/x-icon",
  ".json": "application/json", ".svg": "image/svg+xml",
};

function serveStatic(req, res) {
  let rel;
  try { rel = decodeURIComponent((req.url || "/").split("?")[0]); } catch { return false; }
  if (rel === "/") rel = "/index.html";
  const file = path.normalize(path.join(WEB_DIR, rel));
  if (!file.startsWith(WEB_DIR + path.sep)) return false;
  const type = MIME[path.extname(file)] || "application/octet-stream";
  let real = file;
  let gz = false;
  if (!fs.existsSync(file) && fs.existsSync(file + ".gz")) { real = file + ".gz"; gz = true; }
  if (!fs.existsSync(real) || fs.statSync(real).isDirectory()) return false;
  // Semua fail: pelayar mesti semak dengan pelayan setiap kali (304 jika tidak berubah), supaya
  // selepas kemas kini semua pemain dapat versi yang sama dengan hos.
  const stat = fs.statSync(real);
  const etag = `"${stat.size.toString(16)}-${Math.floor(stat.mtimeMs).toString(16)}"`;
  if (req.headers["if-none-match"] === etag) {
    res.writeHead(304, { ETag: etag, "Cache-Control": "no-cache" });
    res.end();
    return true;
  }
  const headers = {
    "Content-Type": type,
    "Cache-Control": "no-cache",
    ETag: etag,
    // diperlukan oleh sesetengah pelayar untuk Godot (selamat walaupun tanpa thread)
    "Cross-Origin-Opener-Policy": "same-origin",
    "Cross-Origin-Embedder-Policy": "require-corp",
  };
  if (gz) headers["Content-Encoding"] = "gzip";
  res.writeHead(200, headers);
  fs.createReadStream(real).pipe(res);
  return true;
}

const server = http.createServer((req, res) => {
  if (req.url !== "/status" && fs.existsSync(WEB_DIR) && serveStatic(req, res)) return;
  // untuk semakan kesihatan Render dan "bangunkan" pelayan
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end(`Bio-Stesen relay OK. Bilik aktif: ${rooms.size}\n`);
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG });

wss.on("connection", (ws) => {
  ws.room = null;
  ws.peerId = 0;
  ws.isAlive = true;
  ws.on("pong", () => (ws.isAlive = true));

  ws.on("message", (data, isBinary) => {
    if (isBinary) {
      const room = ws.room;
      if (!room || data.length < 4) return;
      const target = data.readInt32LE(0);
      const out = Buffer.from(data); // salin supaya boleh tulis pengirim
      out.writeInt32LE(ws.peerId, 0);
      if (target > 0) {
        const p = room.peers.get(target);
        if (p && p.readyState === p.OPEN) p.send(out, { binary: true });
      } else {
        const skip = target < 0 ? -target : 0;
        for (const [id, p] of room.peers) {
          if (id !== ws.peerId && id !== skip && p.readyState === p.OPEN) p.send(out, { binary: true });
        }
      }
      return;
    }
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      return send(ws, { t: "error", msg: "Mesej tidak sah" });
    }
    if (msg.t === "create") {
      if (ws.room) return;
      const code = makeCode();
      const room = { code, peers: new Map([[1, ws]]), nextId: 2, locked: false };
      rooms.set(code, room);
      ws.room = room;
      ws.peerId = 1;
      send(ws, { t: "created", code, id: 1 });
      log(`bilik ${code} dicipta`);
    } else if (msg.t === "join") {
      if (ws.room) return;
      const code = String(msg.code || "").toUpperCase().trim();
      const room = rooms.get(code);
      if (!room) return send(ws, { t: "error", msg: `Bilik ${code} tidak dijumpai` });
      if (room.locked) return send(ws, { t: "error", msg: "Permainan dalam bilik ini sudah bermula" });
      if (room.peers.size >= MAX_PLAYERS) return send(ws, { t: "error", msg: "Bilik penuh" });
      const id = room.nextId++;
      const peers = [...room.peers.keys()];
      room.peers.set(id, ws);
      ws.room = room;
      ws.peerId = id;
      send(ws, { t: "joined", code, id, peers });
      for (const pid of peers) send(room.peers.get(pid), { t: "peer_connected", id });
      log(`bilik ${code}: pemain ${id} masuk (${room.peers.size} orang)`);
    } else if (msg.t === "lock" && ws.peerId === 1 && ws.room) {
      ws.room.locked = msg.value !== false;
    } else if (msg.t === "kick" && ws.peerId === 1 && ws.room) {
      const p = ws.room.peers.get(msg.id);
      if (p) {
        send(p, { t: "error", msg: "Anda dikeluarkan oleh hos" });
        p.close(1000, "kicked");
      }
    }
  });

  ws.on("close", () => leave(ws));
  ws.on("error", () => leave(ws));
});

// buang sambungan mati setiap 30 saat (juga kekalkan pelayan Render hidup semasa bermain)
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, () => log(`Bio-Stesen relay mendengar pada port ${PORT}`));
