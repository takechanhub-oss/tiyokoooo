const http = require("node:http");
const { WebSocketServer, WebSocket } = require("ws");

const server = http.createServer((_req, res) => {
  res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
  res.end("WebSocket server is running\n");
});

const wss = new WebSocketServer({ noServer: true });

server.on("upgrade", (req, socket, head) => {
  const pathname = new URL(req.url, "http://localhost").pathname;

  if (pathname !== "/ws") {
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit("connection", ws, req);
  });
});

wss.on("connection", (ws) => {
  ws.on("message", (data, isBinary) => {
    if (!isBinary) {
      ws.close(1003, "Binary messages only");
      return;
    }

    // 受信した「IP:バイナリデータ」をフレーム全体で中継する
    const message = toBuffer(data);

    for (const client of wss.clients) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(message, { binary: true });
      }
    }
  });
});

function toBuffer(data) {
  if (Buffer.isBuffer(data)) return data;
  if (Array.isArray(data)) return Buffer.concat(data);
  return Buffer.from(data);
}

const port = Number(process.env.PORT) || 3000;

server.listen(port, "0.0.0.0", () => {
  console.log(`Listening on port ${port}`);
});