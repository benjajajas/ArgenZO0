// argenZOO - servidor de salas (HTTP para el juego + WebSocket para jugar online)
const http = require("http"), fs = require("fs"), path = require("path");
const { WebSocketServer } = require("ws");
const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  if (req.url === "/health") { res.end("ok"); return; }
  res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
  res.end(fs.readFileSync(path.join(__dirname, "index.html")));
});

const wss = new WebSocketServer({ server });
const rooms = new Map();
let nextId = 1;
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const newCode = () => {
  const L = "ABCDEFGHJKLMNPQRSTUVWXYZ"; let s;
  do { s = ""; for (let i = 0; i < 4; i++) s += L[Math.floor(Math.random() * L.length)]; } while (rooms.has(s));
  return s;
};

wss.on("connection", ws => {
  ws.id = nextId++; ws.room = null;
  ws.on("message", raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === "create") {
      const c = newCode();
      rooms.set(c, { host: ws, players: new Map([[ws.id, ws]]) });
      ws.room = c; send(ws, { t: "created", code: c, id: ws.id });
    } else if (m.t === "join") {
      const c = String(m.code || "").toUpperCase(), r = rooms.get(c);
      if (!r || r.players.size >= 8) { send(ws, { t: "error", msg: "Sala no encontrada o llena" }); return; }
      r.players.set(ws.id, ws); ws.room = c;
      send(ws, { t: "joined", code: c, id: ws.id, host: r.host.id });
      send(r.host, { t: "peer", id: ws.id, join: true });
    } else if (ws.room) {
      const r = rooms.get(ws.room); if (!r) return;
      if (m.t === "state" && ws === r.host) { for (const p of r.players.values()) if (p !== ws) send(p, m); }
      else if (m.t === "input") { send(r.host, { ...m, id: ws.id }); }
      else if (m.t === "start" && ws === r.host) { for (const p of r.players.values()) send(p, { t: "start", game: m.game, ids: [...r.players.keys()] }); }
    }
  });
  ws.on("close", () => {
    const r = rooms.get(ws.room); if (!r) return;
    r.players.delete(ws.id);
    if (ws === r.host) { for (const p of r.players.values()) send(p, { t: "closed" }); rooms.delete(ws.room); }
    else send(r.host, { t: "peer", id: ws.id, join: false });
  });
});

setInterval(() => wss.clients.forEach(c => c.ping()), 25000);
server.listen(PORT, () => console.log("argenZOO escuchando en el puerto " + PORT));
