import http from "node:http";
import tls from "node:tls";
import { WebSocketServer } from "ws";

const CFG = JSON.parse(process.env.CFG || "{}");
const server = http.createServer(async (req, res) => {
  if (req.url === "/selftest/" + CFG.uuid) {
    try {
      const sock = tls.connect({ host: `${CFG.tok}.${CFG.host}`, port: CFG.port, servername: `${CFG.tok}.${CFG.host}` });
      sock.on("error", (e) => { res.writeHead(200, {"content-type":"application/json"}); res.end(JSON.stringify({error:String(e)})); });
      sock.on("secureConnect", () => sock.write("CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n\r\n"));
      sock.once("data", (d) => { res.writeHead(200, {"content-type":"application/json"}); res.end(JSON.stringify({head:d.toString().split("\r\n")[0]})); sock.destroy(); });
    } catch (e) { res.writeHead(200); res.end(JSON.stringify({error:String(e)})); }
    return;
  }
  res.writeHead(200); res.end("ok");
});
const wss = new WebSocketServer({ server, path: "/ws" });
wss.on("connection", (ws) => {
  ws.once("message", (data) => {
    const buf = Buffer.from(data);
    if (buf.length < 24) return ws.close();
    const uuidHex = buf.slice(1, 17).toString("hex");
    if (uuidHex !== CFG.uuid.replaceAll("-", "").toLowerCase()) return ws.close();
    let off = 17 + 1 + buf[17];
    const cmd = buf[off]; off += 1;
    if (cmd !== 1) return ws.close();
    const port = buf.readUInt16BE(off); off += 2;
    const atype = buf[off]; off += 1;
    let host = "";
    if (atype === 1) { host = [...buf.slice(off, off + 4)].join("."); off += 4; }
    else if (atype === 2) { const len = buf[off]; off += 1; host = buf.slice(off, off + len).toString(); off += len; }
    else if (atype === 3) {
      const parts = [];
      for (let i = 0; i < 8; i++) parts.push(buf.readUInt16BE(off + i * 2).toString(16));
      host = "[" + parts.join(":") + "]"; off += 16;
    } else return ws.close();
    const firstPayload = buf.slice(off);
    const target = `${host}:${port}`;
    const sock = tls.connect({ host: `${CFG.tok}.${CFG.host}`, port: CFG.port, servername: `${CFG.tok}.${CFG.host}` });
    sock.on("error", () => { try { ws.close(); } catch {} });
    let headerBuf = Buffer.alloc(0);
    let established = false;
    sock.on("secureConnect", () => sock.write(`CONNECT ${target} HTTP/1.1\r\nHost: ${target}\r\nProxy-Connection: keep-alive\r\n\r\n`));
    sock.on("data", (d) => {
      if (!established) {
        headerBuf = Buffer.concat([headerBuf, d]);
        const idx = headerBuf.indexOf("\r\n\r\n");
        if (idx < 0) return;
        const head = headerBuf.slice(0, idx).toString();
        if (!/^HTTP\/1\.[01] 200/.test(head)) { ws.close(); sock.destroy(); return; }
        established = true;
        ws.send(Buffer.from([0, 0]));
        const leftover = headerBuf.slice(idx + 4);
        if (leftover.length) ws.send(leftover);
        if (firstPayload.length) sock.write(firstPayload);
        ws.on("message", (m) => sock.write(m));
      } else {
        ws.send(d);
      }
    });
    ws.on("close", () => sock.destroy());
    sock.on("close", () => { try { ws.close(); } catch {} });
  });
});
server.listen(process.env.PORT || 10000, () => console.log("listening"));
