// Пыльный рубеж — сервер онлайна.
// Матч считает игра того, кто создал комнату. Сервер только пересылает сообщения между игроками.
//   /host?v=4.3            -> создаёт комнату и отвечает "ROOM|КОД"
//   /join?code=AB2CD&v=4.3 -> входит в комнату
//   /rooms                -> список открытых комнат (JSON)
// Сообщения игроков приходят хосту как "<номер>|json", ответы хоста идут как "<номер>|json" или "A|json" (всем).
const http = require('http');
const { randomInt } = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 10000;
const MAX_ROOMS = 200, MAX_PLAYERS = 9, ABC = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const rooms = new Map();   // код -> { host, clients, next, v }
const misses = new Map();  // адрес -> неверные коды за последнюю минуту

// что показываем в списке: всё от хоста проверяем и обрезаем
const txt = (s, n) => String(s === undefined || s === null ? '' : s).replace(/[<>\u0000-\u001f]/g, '').slice(0, n);
const num = (x, a, b) => Math.max(a, Math.min(b, Math.floor(+x) || 0));
function list() {
  const out = [];
  for (const [code, r] of rooms) if (r.info && r.info.pub && open(r.host)) out.push({ code, v: r.v, name: r.info.name, map: r.info.map, mode: r.info.mode, size: r.info.size, live: r.info.live, st: r.info.st, left: Math.max(0, r.info.left - Math.round((Date.now() - r.info.at) / 1000)), sc: r.info.sc, players: r.clients.size + 1, max: r.info.max });
  return out.sort((a, b) => (a.players >= a.max) - (b.players >= b.max) || b.players - a.players).slice(0, 60);
}
const server = http.createServer((req, res) => {
  if (String(req.url).split('?')[0] === '/rooms') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify(list()));
  }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' });
  let n = 0; for (const r of rooms.values()) n += r.clients.size + 1;
  res.end('Сервер «Пыльный рубеж» работает. Комнат: ' + rooms.size + ', игроков: ' + n);
});
const wss = new WebSocketServer({ noServer: true, maxPayload: 131072, perMessageDeflate: false });

const open = ws => ws && ws.readyState === 1;
const say = (ws, d) => { if (open(ws) && ws.bufferedAmount < 1048576) ws.send(d); };
const bye = (ws, o) => { try { ws.send(JSON.stringify(o)); } catch (e) {} setTimeout(() => { try { ws.close(); } catch (e) {} }, 300); };
function newCode() {
  for (;;) { let c = ''; for (let i = 0; i < 5; i++) c += ABC[randomInt(ABC.length)]; if (!rooms.has(c)) return c; }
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
  const code = newCode(), room = { host: ws, clients: new Map(), next: 1, v, info: null }, ok = limiter(600);
  rooms.set(code, room); ws.send('ROOM|' + code);
  ws.on('message', buf => {
    if (!ok()) return;
    const d = buf.toString(); if (d === 'PING') return;
    const i = d.indexOf('|'); if (i < 1) return;
    const to = d.slice(0, i), body = d.slice(i + 1);
    if (to === 'A') {
      for (const c of room.clients.values()) say(c, body);
      if (body === '{"t":"bye"}') { rooms.delete(code); ws.close(); } // хост вышел: комнаты больше нет
    }
    else if (to === 'INFO') {
      try {
        const o = JSON.parse(body.slice(0, 600));
        room.info = { pub: !!o.pub, name: txt(o.name, 16) || 'Игрок', map: txt(o.map, 24), mode: o.mode === 'bomb' ? 'bomb' : 'tdm', size: num(o.size, 1, 10), max: num(o.max, 2, MAX_PLAYERS + 1), live: !!o.live,
          st: ['wait', 'load', 'warm', 'live', 'over'].includes(o.st) ? o.st : '', left: num(o.left, 0, 600), at: Date.now(), sc: Array.isArray(o.sc) ? [num(o.sc[0], 0, 99), num(o.sc[1], 0, 99)] : [0, 0] };
      } catch (e) {}
    }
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
  if (room.clients.size >= Math.min(MAX_PLAYERS, room.info && room.info.pub ? room.info.max - 1 : MAX_PLAYERS)) return bye(ws, { t: 'full' });
  const id = room.next++, ok = limiter(120); room.clients.set(id, ws);
  ws.on('message', buf => {
    if (!ok() || buf.length > 16384) return;
    const d = buf.toString(); if (d === 'PING' || d[0] !== '{') return;
    say(room.host, id + '|' + d);
    if (d === '{"t":"leave"}') { room.clients.delete(id); ws.close(); } // место сразу свободно
  });
  ws.on('close', () => { if (room.clients.delete(id)) say(room.host, id + '|LEAVE'); });
}

setInterval(() => misses.clear(), 60000);
// закрываем оборвавшиеся подключения
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; try { ws.ping(); } catch (e) {} } }, 25000);

server.listen(PORT, '0.0.0.0', () => console.log('Сервер запущен, порт ' + PORT));
