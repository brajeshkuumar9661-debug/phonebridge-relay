const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const publicDir = path.join(__dirname, 'public');

const server = http.createServer((req, res) => {
  const urlPath = req.url.split('?')[0];
  if (urlPath === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, hosts: hosts.size }));
    return;
  }
  const filePath = urlPath === '/manifest.json'
    ? path.join(publicDir, 'manifest.json')
    : path.join(publicDir, 'index.html');
  const mime = urlPath === '/manifest.json' ? 'application/manifest+json' : 'text/html; charset=utf-8';
  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404);
      res.end('Not found');
      return;
    }
    res.writeHead(200, { 'Content-Type': mime, 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ noServer: true });
const hosts = new Map(); // deviceId -> { ws, info }
const ctrls = new Set(); // { ws, targetId }

function broadcastDeviceList() {
  const list = [];
  for (const [id, h] of hosts.entries()) {
    list.push({ id, ...h.info });
  }
  const msg = JSON.stringify({ type: 'devices', devices: list });
  for (const c of ctrls) {
    if (c.ws.readyState === 1) c.ws.send(msg);
  }
}

server.on('upgrade', (req, socket, head) => {
  const urlPath = req.url.split('?')[0];
  if (urlPath !== '/ws/host' && urlPath !== '/ws/ctrl') {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    if (urlPath === '/ws/host') handleHost(ws);
    else handleCtrl(ws);
  });
});

function handleHost(ws) {
  let deviceId = null;

  ws.on('message', (data, isBinary) => {
    if (isBinary) {
      if (!deviceId) return;
      for (const c of ctrls) {
        if (c.targetId === deviceId && c.ws.readyState === 1) {
          c.ws.send(data, { binary: true });
        }
      }
      return;
    }
    try {
      const msg = JSON.parse(data.toString());
      if (msg.type === 'register' || msg.type === 'telemetry') {
        deviceId = msg.deviceId || deviceId || ('dev_' + Math.random().toString(36).slice(2, 8));
        hosts.set(deviceId, {
          ws,
          info: {
            deviceName: msg.deviceName || 'Android Phone',
            phoneNumber: msg.phoneNumber || '',
            battery: msg.battery ?? -1,
            charging: !!msg.charging,
            tempC: msg.tempC ?? 0,
            screenW: msg.screenW || 1080,
            screenH: msg.screenH || 2400
          }
        });
        broadcastDeviceList();
        if (msg.type === 'telemetry') {
          for (const c of ctrls) {
            if (c.targetId === deviceId && c.ws.readyState === 1) {
              c.ws.send(JSON.stringify(msg));
            }
          }
        }
      } else if (deviceId) {
        for (const c of ctrls) {
          if (c.targetId === deviceId && c.ws.readyState === 1) {
            c.ws.send(data.toString());
          }
        }
      }
    } catch (_) {}
  });

  ws.on('close', () => {
    if (deviceId) {
      hosts.delete(deviceId);
      broadcastDeviceList();
    }
  });
}

function handleCtrl(ws) {
  const client = { ws, targetId: null };
  ctrls.add(client);

  // Send current device list immediately
  const list = [];
  for (const [id, h] of hosts.entries()) list.push({ id, ...h.info });
  ws.send(JSON.stringify({ type: 'devices', devices: list }));

  ws.on('message', (data) => {
    try {
      const msg = JSON.parse(data.toString());
      if (msg.type === 'select') {
        client.targetId = msg.deviceId;
        const h = hosts.get(client.targetId);
        if (h && h.ws.readyState === 1) {
          ws.send(JSON.stringify({ type: 'selected', deviceId: client.targetId, ...h.info }));
        }
        return;
      }
      if (client.targetId) {
        const h = hosts.get(client.targetId);
        if (h && h.ws.readyState === 1) {
          h.ws.send(data.toString());
        }
      }
    } catch (_) {}
  });

  ws.on('close', () => {
    ctrls.delete(client);
  });
}

server.listen(PORT, () => {
  console.log(`PhoneBridge Relay listening on :${PORT}`);
});

setInterval(() => {
  for (const [, h] of hosts.entries()) {
    if (h.ws.readyState === 1) h.ws.ping();
  }
  for (const c of ctrls) {
    if (c.ws.readyState === 1) c.ws.ping();
  }
}, 20000);
