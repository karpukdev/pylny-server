// Пыльный рубеж — сервер онлайна.
// Матч считает игра того, кто создал комнату. Сервер только пересылает сообщения между игроками.
//   /host?v=4.3            -> создаёт комнату и отвечает "ROOM|КОД"
//   /join?code=AB2CD&v=4.3 -> входит в комнату
// Сообщения игроков приходят хосту как "<номер>|json", ответы хоста идут как "<номер>|json" или "A|json" (всем).
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const MAX_ROOMS = 200, MAX_PLAYERS = 9, ABC = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const rooms = new Map();   // код -> { host, clients, next, v }
const misses = new Map();  // адрес -> неверные коды за последнюю минуту

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' });
  let n = 0; for (const r of rooms.values()) n += r.clients.size + 1;
  res.end('Сервер «Пыльный рубеж» работает. Комнат: ' + rooms.size + ', игроков: ' + n);
});
const wss = new WebSocketServer({ noServer: true, maxPayload: 131072, perMessageDeflate: false });

const open = ws => ws && ws.readyState === 1;
const say = (ws, d) => { if (open(ws) && ws.bufferedAmount < 1048576) ws.send(d); };
const bye = (ws, o) => { try { ws.send(JSON.stringify(o)); } catch (e) {} setTimeout(() => { try { ws.close(); } catch (e) {} }, 300); };
function newCode() {
  for (;;) { let c = ''; for (let i = 0; i < 5; i++) c += ABC[require('crypto').randomInt(ABC.length)]; if (!rooms.has(c)) return c; }
}
// не больше max сообщений в секунду с одного подключения
function limiter(max) { let t = 0, n = 0; return () => { const s = Date.now(); if (s - t > 1000) { t = s; n = 0; } return ++n <= max; }; }

server.on('upgrade', (req, sock, head) => {
  let u; try { u = new URL(req.url, 'http://x'); } catch (e) { return sock.destroy(); }
  if (u.pathname !== '/host' && u.pathname !== '/join') return sock.destroy();
  const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  wss.handleUpgrade(req, sock, head, ws => {
    ws.alive = true; ws.on('pong', () => { ws.alive = true; }); ws.on('error', () => {});
    const v = (u.searchParams.get('v') || '').slice(0, 12);
    if (u.pathname === '/host') hostRoom(ws, v); else joinRoom(ws, v, (u.searchParams.get('code') || '').toUpperCase().slice(0, 8), ip);
  });
});

function hostRoom(ws, v) {
  if (rooms.size >= MAX_ROOMS) return bye(ws, { t: 'busy' });
  const code = newCode(), room = { host: ws, clients: new Map(), next: 1, v }, ok = limiter(600);
  rooms.set(code, room); ws.send('ROOM|' + code);
  ws.on('message', buf => {
    if (!ok()) return;
    const d = buf.toString(); if (d === 'PING') return;
    const i = d.indexOf('|'); if (i < 1) return;
    const to = d.slice(0, i), body = d.slice(i + 1);
    if (to === 'A') for (const c of room.clients.values()) say(c, body);
    else if (to === 'KICK') { const c = room.clients.get(+body); if (c) bye(c, { t: 'kick' }); }
    else say(room.clients.get(+to), body);
  });
  ws.on('close', () => { rooms.delete(code); for (const c of room.clients.values()) try { c.close(); } catch (e) {} room.clients.clear(); });
}

function joinRoom(ws, v, code, ip) {
  if ((misses.get(ip) || 0) > 20) return bye(ws, { t: 'wait' });
  const room = rooms.get(code);
  if (!room) { misses.set(ip, (misses.get(ip) || 0) + 1); return bye(ws, { t: 'noroom' }); }
  if (room.v !== v) return bye(ws, { t: 'ver', v: room.v });
  if (room.clients.size >= MAX_PLAYERS) return bye(ws, { t: 'full' });
  const id = room.next++, ok = limiter(120); room.clients.set(id, ws);
  ws.on('message', buf => {
    if (!ok() || buf.length > 16384) return;
    const d = buf.toString(); if (d === 'PING' || d[0] !== '{') return;
    say(room.host, id + '|' + d);
  });
  ws.on('close', () => { if (room.clients.delete(id)) say(room.host, id + '|LEAVE'); });
}

setInterval(() => misses.clear(), 60000);
// закрываем оборвавшиеся подключения
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch (e) {} } }, 25000);

server.listen(PORT, '0.0.0.0', () => console.log('Сервер запущен, порт ' + PORT));
