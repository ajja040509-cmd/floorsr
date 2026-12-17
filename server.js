// Сервер комнат для «Подвинься». Хранит состояние комнат в памяти и рассылает изменения всем участникам.
// Комната живёт, пока в ней кто-то есть, и ещё 30 минут после выхода последнего.
const http = require('http');
const { WebSocketServer } = require('ws');
const srv = http.createServer((q, r) => r.end('podvinsya relay v2 ok'));
const wss = new WebSocketServer({ server: srv, maxPayload: 1e6 });
const rooms = new Map();
const send = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));
const apply = (st, op, p, d) => {
  if (op === 'set') st[p] = d;
  else if (op === 'update') { if (st[p]) st[p] = Object.assign({}, st[p], d); }
  else if (op === 'delete') delete st[p];
};
wss.on('connection', ws => {
  let room = null, code = '';
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === 'ping') return send(ws, { t: 'pong', c: m.c, s: Date.now() });
    if ((m.t === 'host' || m.t === 'join') && !room) {
      const c = String(m.c || '').slice(0, 12); let r = rooms.get(c);
      if (m.t === 'host') {
        if (r) return send(ws, { t: 'err', e: 'Код занят, попробуй ещё раз' });
        r = { store: {}, clients: new Set() }; rooms.set(c, r);
      } else if (!r) {
        // комната пропала (перезапуск сервера) — восстанавливаем из копии клиента
        if (m.store && Object.keys(m.store).length && rooms.size < 500) { r = { store: m.store, clients: new Set() }; rooms.set(c, r); }
        else return send(ws, { t: 'err', e: 'Комната не найдена' });
      }
      clearTimeout(r.timer); room = r; code = c; r.clients.add(ws);
      return send(ws, { t: 'full', store: r.store });
    }
    if (room && m.t === 'w') {
      apply(room.store, m.op, m.p, m.d);
      const out = JSON.stringify({ t: 'ch', op: m.op, p: m.p, d: m.d });
      room.clients.forEach(c => c.readyState === 1 && c.send(out));
    }
  });
  ws.on('close', () => {
    if (!room) return;
    room.clients.delete(ws);
    if (!room.clients.size) { const r = room, c = code; r.timer = setTimeout(() => { if (rooms.get(c) === r) rooms.delete(c); }, 30 * 60 * 1000); }
  });
});
setInterval(() => wss.clients.forEach(c => c.ping()), 25000);
srv.listen(process.env.PORT || 8080, () => console.log('relay on', process.env.PORT || 8080));
