// argenZOO - servidor: juego (HTTP) + salas con codigo + emparejamiento (WebSocket)
const http = require("http"), fs = require("fs"), path = require("path");
const { WebSocketServer } = require("ws");
const PORT = process.env.PORT || 3000;
const WAIT = 6;                       // segundos de espera antes de completar con bots
const GAMES = ["ice", "flood", "ball"]; // juegos con online

const server = http.createServer((req, res) => {
  if (req.url === "/health") { res.end("ok"); return; }
  res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
  res.end(fs.readFileSync(path.join(__dirname, "index.html")));
});

const wss = new WebSocketServer({ server });
const rooms = new Map();
const queues = {};
let nextId = 1;
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
const newCode = () => {
  const L = "ABCDEFGHJKLMNPQRSTUVWXYZ"; let s;
  do { s = ""; for (let i = 0; i < 4; i++) s += L[Math.floor(Math.random() * L.length)]; } while (rooms.has(s));
  return s;
};
function qLeave(ws) {
  if (!ws.q) return;
  const Q = queues[ws.q];
  if (Q) { Q.list = Q.list.filter(x => x !== ws); if (!Q.list.length) delete queues[ws.q]; }
  ws.q = null;
}
function startMatch(g, Q) {
  const list = Q.list.splice(0, 8);
  if (!Q.list.length) delete queues[g]; else Q.t0 = Date.now();
  const c = newCode();
  rooms.set(c, { host: list[0], players: new Map(list.map(w => [w.id, w])) });
  const ids = list.map(w => w.id), ais = list.map(w => w.ai);
  list.forEach(w => { w.q = null; w.room = c; send(w, { t: "matched", code: c, id: w.id, host: w === list[0], game: g, ids, ais }); });
}

wss.on("connection", ws => {
  ws.id = nextId++; ws.room = null; ws.q = null; ws.ai = 0;
  ws.on("message", raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === "queue") {
      if (!GAMES.includes(m.game) || ws.room) return;
      qLeave(ws); ws.ai = m.ai | 0; ws.q = m.game;
      const Q = queues[m.game] || (queues[m.game] = { list: [], t0: Date.now() });
      if (!Q.list.length) Q.t0 = Date.now();
      Q.list.push(ws);
    } else if (m.t === "unqueue") {
      qLeave(ws);
    } else if (m.t === "create") {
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
    qLeave(ws);
    const r = rooms.get(ws.room); if (!r) return;
    r.players.delete(ws.id);
    if (ws === r.host) { for (const p of r.players.values()) send(p, { t: "closed" }); rooms.delete(ws.room); }
    else send(r.host, { t: "peer", id: ws.id, join: false });
  });
});

setInterval(() => {
  for (const g of Object.keys(queues)) {
    const Q = queues[g]; if (!Q) continue;
    const left = Math.max(0, WAIT - Math.floor((Date.now() - Q.t0) / 1000));
    Q.list.forEach(w => send(w, { t: "queue", n: Q.list.length, left }));
    if (Q.list.length >= 8 || (left === 0 && Q.list.length >= 1)) startMatch(g, Q);
  }
}, 1000);
setInterval(() => wss.clients.forEach(c => c.ping()), 25000);
server.listen(PORT, () => console.log("argenZOO escuchando en el puerto " + PORT));
