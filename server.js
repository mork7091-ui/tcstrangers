const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static("public"));

io.use((socket, next) => {
  const need = process.env.ACCESS_CODE;
  if (need && socket.handshake.auth?.code !== need) return next(new Error("code"));
  next();
});

const queue = [];
const partners = new Map();
const reports = new Map();
const banned = new Set();

const broadcastOnline = () => io.emit("online", io.engine.clientsCount);

function leave(socket, notify = true) {
  const i = queue.indexOf(socket);
  if (i !== -1) queue.splice(i, 1);
  const p = partners.get(socket.id);
  if (p) {
    partners.delete(socket.id);
    partners.delete(p.id);
    if (notify) p.emit("partner-left");
  }
}

function match(socket) {
  leave(socket);
  while (queue.length) {
    const other = queue.shift();
    if (other.connected && other.id !== socket.id) {
      partners.set(socket.id, other);
      partners.set(other.id, socket);
      socket.emit("matched");
      other.emit("matched");
      return;
    }
  }
  queue.push(socket);
  socket.emit("waiting");
}

io.on("connection", (socket) => {
  if (banned.has(socket.id)) return socket.disconnect(true);
  broadcastOnline();

  let last = 0;
  socket.on("find", () => match(socket));
  socket.on("end", () => leave(socket));

  socket.on("msg", (text) => {
    const p = partners.get(socket.id);
    const now = Date.now();
    if (!p || typeof text !== "string" || now - last < 300) return;
    last = now;
    p.emit("msg", text.slice(0, 1000));
  });

  socket.on("typing", (v) => partners.get(socket.id)?.emit("typing", !!v));

  socket.on("report", () => {
    const p = partners.get(socket.id);
    if (!p) return;
    const n = (reports.get(p.id) || 0) + 1;
    reports.set(p.id, n);
    if (n >= 3) { banned.add(p.id); p.disconnect(true); }
  });

  socket.on("disconnect", () => { leave(socket); broadcastOnline(); });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("Running on " + PORT));
