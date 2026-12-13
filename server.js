// =====================================================================
// ALVO — servidor (Node.js + ws)
// Serve o jogo (HTTP), as salas online (WebSocket em /ws)
// e confere o código do dono (POST /dono, código na variável DONO_CODE).
// =====================================================================
'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = +process.env.PORT || 8080;
const DONO_CODE = String(process.env.DONO_CODE || '');
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);
const INDEX = path.join(__dirname, 'index.html');

// ---------- código do dono ----------
const tries = new Map(); // ip -> {n, t}
function donoOk(code, ip) {
  const now = Date.now(), t = tries.get(ip) || { n: 0, t: now };
  if (now - t.t > 10 * 60 * 1000) { t.n = 0; t.t = now; }
  t.n++; tries.set(ip, t);
  if (t.n > 20) return false; // no máximo 20 tentativas a cada 10 min
  if (!DONO_CODE || typeof code !== 'string') return false;
  const a = crypto.createHash('sha256').update(code).digest(), b = crypto.createHash('sha256').update(DONO_CODE).digest();
  return crypto.timingSafeEqual(a, b);
}

// ---------- HTTP ----------
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'content-type': 'application/json' }); return res.end(JSON.stringify({ ok: true, salas: rooms.size, jogadores: wss.clients.size })); }
  if (url === '/dono' && req.method === 'POST') {
    let body = '';
    req.on('data', c => { body += c; if (body.length > 2000) req.destroy(); });
    req.on('end', () => {
      let code = ''; try { code = JSON.parse(body).code; } catch (e) { }
      const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: donoOk(code, ip) }));
    });
    return;
  }
  if (url === '/' || url === '/index.html') {
    return fs.readFile(INDEX, (err, buf) => {
      if (err) { res.writeHead(500); return res.end('Erro'); }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' }); res.end(buf);
    });
  }
  res.writeHead(404); res.end('Não encontrado');
});

// ---------- salas (WebSocket) ----------
const rooms = new Map(); // nome -> Set(ws)
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 8192 });
const send = (ws, o) => { if (ws.readyState === 1) ws.send(JSON.stringify(o)); };
function leave(ws) {
  if (!ws.room) return;
  const R = rooms.get(ws.room);
  if (R) { R.delete(ws); for (const o of R) send(o, { t: 'left', peer: ws.id }); if (!R.size) rooms.delete(ws.room); }
  ws.room = null; ws.pres = {};
}
wss.on('connection', ws => {
  ws.id = crypto.randomBytes(6).toString('hex'); ws.pres = {}; ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    if (raw.length > 4096) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (m.t === 'join') {
      leave(ws);
      const n = String(m.room || '').toLowerCase().slice(0, 48);
      if (!/^[a-z0-9][a-z0-9_.-]*$/.test(n)) return;
      if (!rooms.has(n)) rooms.set(n, new Set());
      const R = rooms.get(n);
      if (R.size >= 12) return send(ws, { t: 'full' });
      R.add(ws); ws.room = n;
      send(ws, { t: 'joined', me: ws.id, peers: [...R].filter(o => o !== ws).map(o => ({ peer: o.id, presence: o.pres })) });
      log('sala', n, 'agora com', R.size);
    } else if (m.t === 'p' && ws.room && m.d && typeof m.d === 'object') {
      Object.assign(ws.pres, m.d);
      const R = rooms.get(ws.room);
      if (R) for (const o of R) if (o !== ws) send(o, { t: 'p', peer: ws.id, presence: ws.pres });
    } else if (m.t === 'leave') leave(ws);
  });
  ws.on('close', () => leave(ws));
});
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch (e) { } } }, 25000);

server.listen(PORT, () => log(`ALVO no ar: http://localhost:${PORT}  (salas em /ws)  ${DONO_CODE ? 'código do dono configurado' : 'ATENÇÃO: DONO_CODE não configurado'}`));
