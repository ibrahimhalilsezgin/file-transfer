import express from "express";
import { createServer } from "http";
import { WebSocketServer, WebSocket } from "ws";
import { randomUUID } from "crypto";
import { fileURLToPath } from "url";
import { dirname, join } from "path";

const __dirname = dirname(fileURLToPath(import.meta.url));
const app = express();
const server = createServer(app);
const wss = new WebSocketServer({ server });

// Room → Map<clientId, ws>
const rooms = new Map<string, Map<string, WebSocket>>();

app.get("/", (_req, res) => res.sendFile(join(__dirname, "index.html")));

// Oda oluştur — rastgele ID döner
app.post("/create-room", (_req, res) => {
  const roomId = randomUUID().slice(0, 8);
  rooms.set(roomId, new Map());
  res.json({ roomId });
});

// Oda sayfası — aynı HTML, roomId client-side URL'den okunur
app.get("/room/:id", (_req, res) => res.sendFile(join(__dirname, "index.html")));

wss.on("connection", (ws) => {
  let clientId = randomUUID();
  let roomId: string | null = null;

  ws.on("message", (raw) => {
    let msg: any;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    if (msg.type === "join") {
      roomId = msg.roomId;
      if (!rooms.has(roomId!)) rooms.set(roomId!, new Map());
      rooms.get(roomId!)!.set(clientId, ws);
      ws.send(JSON.stringify({ type: "id", id: clientId }));
      broadcastPeers(roomId!);
      return;
    }

    if (!roomId) return;

    // Signaling relay — sadece aynı odadaki hedef
    if (["offer", "answer", "ice-candidate"].includes(msg.type) && msg.target) {
      const room = rooms.get(roomId);
      const target = room?.get(msg.target);
      if (target && target.readyState === WebSocket.OPEN) {
        target.send(JSON.stringify({ ...msg, from: clientId }));
      }
    }
  });

  ws.on("close", () => {
    if (roomId && rooms.has(roomId)) {
      const room = rooms.get(roomId)!;
      room.delete(clientId);
      if (room.size === 0) rooms.delete(roomId);
      else broadcastPeers(roomId);
    }
  });
});

function broadcastPeers(roomId: string) {
  const room = rooms.get(roomId);
  if (!room) return;
  const peers = [...room.keys()];
  const msg = JSON.stringify({ type: "peers", peers });
  for (const ws of room.values()) {
    if (ws.readyState === WebSocket.OPEN) ws.send(msg);
  }
}

const PORT = Number(process.env.PORT) || 3000;
server.listen(PORT, '0.0.0.0', () => console.log(`http://localhost:${PORT}`));
