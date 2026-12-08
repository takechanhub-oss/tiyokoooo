const http = require("node:http");
const { WebSocketServer, WebSocket } = require("ws");

const server = http.createServer((_req, res) => {
  res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
  res.end("WebSocket server is running\n");
});

const wss = new WebSocketServer({ noServer: true });
let nextClientId = 1;

function log(event, details = {}) {
  console.log(JSON.stringify({
    time: new Date().toISOString(),
    event,
    ...details,
  }));
}

server.on("upgrade", (req, socket, head) => {
  const pathname = new URL(req.url, "http://localhost").pathname;

  log("upgrade_request", {
    path: pathname,
    remoteAddress: req.socket.remoteAddress,
  });

  if (pathname !== "/ws") {
    log("upgrade_rejected", { reason: "wrong_path", path: pathname });
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit("connection", ws, req);
  });
});

wss.on("connection", (ws, req) => {
  const clientId = nextClientId++;

  log("client_connected", {
    clientId,
    path: req.url,
    clients: wss.clients.size,
  });

  ws.on("message", (data, isBinary) => {
    if (!isBinary) {
      log("text_message_rejected", { clientId });
      ws.close(1003, "Binary messages only");
      return;
    }

    const message = toBuffer(data);
    const header = getHeader(message);

    let sent = 0;

    for (const client of wss.clients) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(message, { binary: true });
        sent++;
      }
    }

    log("binary_broadcast", {
      clientId,
      bytes: message.length,
      header,
      recipients: sent,
    });
  });

  ws.on("close", (code, reason) => {
    log("client_disconnected", {
      clientId,
      code,
      reason: reason.toString(),
      clients: wss.clients.size,
    });
  });

  ws.on("error", (error) => {
    log("client_error", {
      clientId,
      message: error.message,
    });
  });
});

function toBuffer(data) {
  if (Buffer.isBuffer(data)) return data;
  if (Array.isArray(data)) return Buffer.concat(data);
  return Buffer.from(data);
}

function getHeader(buffer) {
  const colonIndex = buffer.indexOf(0x3a); // ":" の位置
  if (colonIndex < 0) return "(no header)";

  // コロンより前だけをログ用テキストとして読む
  return `${buffer.subarray(0, colonIndex).toString("utf8")}:`;
}

server.on("error", (error) => {
  log("server_error", { message: error.message });
});

const port = Number(process.env.PORT) || 3000;

server.listen(port, "0.0.0.0", () => {
  log("server_listening", { port });
});
