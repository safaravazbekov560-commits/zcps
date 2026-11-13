'use strict';
/* ZCP — свой сервер: онлайн-комнаты, аккаунты, Z-Coin, выдача и админка.
   Запуск: ZCP_ADMIN_PASSWORD=твой_пароль node server.js */
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = +process.env.PORT || 8080;
const ADMIN_PW = process.env.ZCP_ADMIN_PASSWORD || '';
const DATA_FILE = process.env.ZCP_DATA || path.join(__dirname, 'data.json');
const PUB = path.join(__dirname, 'public');
if (ADMIN_PW.length < 4) { console.error('ОШИБКА: задай переменную ZCP_ADMIN_PASSWORD (минимум 4 символа) — это пароль админки.'); process.exit(1); }

/* ---------- данные ---------- */
const DEFAULT_SHOP = {
  packs: [ // прайс на Z-Coin за реальные рубли (продаёшь сам и выдаёшь в админке или промокодом)
    { id: 'z50', z: 50, rub: 19 }, { id: 'z150', z: 150, rub: 49 },
    { id: 'z400', z: 400, rub: 99 }, { id: 'z1000', z: 1000, rub: 199 }],
  items: [ // за что игроки тратят Z-Coin
    { sku: 'm100k', name: '100 000 ₽', ic: '💰', price: 10, grant: { money: 100000 } },
    { sku: 'm1m', name: '1 000 000 ₽', ic: '💰', price: 80, grant: { money: 1000000 } },
    { sku: 'food', name: 'Еда ×5', ic: '🍽', price: 5, grant: { items: ['food'] } },
    { sku: 'hook', name: 'Крюк-кошка', ic: '🪝', price: 15, grant: { items: ['hook'] } },
    { sku: 'axe', name: 'Топор', ic: '🪓', price: 15, grant: { items: ['axe'] } },
    { sku: 'stam', name: '+50 к силам', ic: '💪', price: 20, grant: { items: ['stam'] } },
    { sku: 'flat', name: 'Квартира', ic: '🏠', price: 60, grant: { items: ['flat'] } },
    { sku: 'house', name: 'Дом', ic: '🏡', price: 120, grant: { items: ['house'] } }]
};
let DB = { secret: crypto.randomBytes(32).toString('hex'), players: {}, shop: DEFAULT_SHOP, codes: {}, log: [] };
try { const d = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')); DB = Object.assign(DB, d); if (!DB.shop) DB.shop = DEFAULT_SHOP; } catch (e) { }
let dirty = false;
const save = () => { dirty = true; };
function flush() {
  if (!dirty) return; dirty = false;
  try { const tmp = DATA_FILE + '.tmp'; fs.writeFileSync(tmp, JSON.stringify(DB)); fs.renameSync(tmp, DATA_FILE); } catch (e) { console.error('save fail', e.message); }
}
setInterval(flush, 3000);
for (const s of ['SIGINT', 'SIGTERM']) process.on(s, () => { dirty = true; flush(); process.exit(0); });
const logAdd = (who, what) => { DB.log.push({ t: Date.now(), who, what }); if (DB.log.length > 500) DB.log.splice(0, DB.log.length - 500); save(); };
const sha = s => crypto.createHash('sha256').update(String(s)).digest('hex');
const clean = (s, n) => String(s == null ? '' : s).replace(/[\u0000-\u001f<>]/g, '').slice(0, n);

/* ---------- игроки ---------- */
const online = new Map(); // id -> {ws, room, name, rate}
function getP(id) { return DB.players[id]; }
function pub(p) { return { id: p.id, name: p.name, z: p.z, ban: !!p.ban, seen: p.seen, created: p.created, pending: p.pending.length, online: online.has(p.id), room: online.has(p.id) ? online.get(p.id).room : null }; }
function sendTo(id, m) { const c = online.get(id); if (c && c.ws.readyState === 1) try { c.ws.send(JSON.stringify(m)); } catch (e) { } }
function pushGrant(p, g) { // g: {z, money, items, msg}
  g = { id: crypto.randomBytes(5).toString('hex'), money: Math.max(0, Math.floor(+g.money || 0)), items: (g.items || []).slice(0, 20).map(x => clean(x, 40)), msg: clean(g.msg, 120) };
  if (g.money || g.items.length) { p.pending.push(g); sendTo(p.id, { t: 'grant', g }); }
  save();
}
function giveZ(p, z, why) { z = Math.floor(+z || 0); if (!z) return; p.z = Math.max(0, p.z + z); logAdd('z', p.name + ' ' + (z > 0 ? '+' : '') + z + ' Z — ' + why); sendTo(p.id, { t: 'z', z: p.z }); save(); }

/* ---------- админ-токены ---------- */
function mkTok() { const exp = Date.now() + 12 * 3600e3, b = String(exp); return b + '.' + crypto.createHmac('sha256', DB.secret).update(b).digest('hex'); }
function okTok(t) { t = String(t || ''); const [e, h] = t.split('.'); if (!e || !h || +e < Date.now()) return false; const x = crypto.createHmac('sha256', DB.secret).update(e).digest('hex'); return h.length === x.length && crypto.timingSafeEqual(Buffer.from(h), Buffer.from(x)); }
const fails = new Map();
function throttle(ip) { const f = fails.get(ip) || { n: 0, t: 0 }; if (Date.now() - f.t > 15 * 60e3) { f.n = 0; } return f.n >= 8; }
function failed(ip) { const f = fails.get(ip) || { n: 0, t: 0 }; f.n++; f.t = Date.now(); fails.set(ip, f); }

/* ---------- HTTP ---------- */
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.json': 'application/json', '.png': 'image/png', '.svg': 'image/svg+xml', '.webmanifest': 'application/manifest+json' };
function cors(res) { res.setHeader('Access-Control-Allow-Origin', '*'); res.setHeader('Access-Control-Allow-Headers', 'Authorization, Content-Type'); res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS'); }
const J = (res, code, o) => { cors(res); res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(o)); };
function body(req) { return new Promise(r => { let b = ''; req.on('data', c => { b += c; if (b.length > 2e6) req.destroy(); }); req.on('end', () => { try { r(JSON.parse(b || '{}')); } catch (e) { r({}); } }); }); }
function file(res, p, type) { fs.readFile(p, (e, d) => { if (e) { res.writeHead(404); return res.end('Не найдено'); } res.writeHead(200, { 'Content-Type': type || MIME[path.extname(p)] || 'application/octet-stream', 'Cache-Control': 'no-cache' }); res.end(d); }); }

const server = http.createServer(async (req, res) => {
  const u = new URL(req.url, 'http://x'), p = u.pathname, ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  if (req.method === 'OPTIONS') { cors(res); res.writeHead(204); return res.end(); }
  if (p === '/health') return J(res, 200, { ok: true, online: online.size });
  if (p === '/api/shop') return J(res, 200, DB.shop);
  if (p.startsWith('/api/admin/')) {
    const r = p.slice(11);
    if (r === 'login' && req.method === 'POST') {
      if (throttle(ip)) return J(res, 429, { err: 'Слишком много попыток, подожди 15 минут' });
      const b = await body(req); const a = Buffer.from(sha(b.password)), c = Buffer.from(sha(ADMIN_PW));
      if (!crypto.timingSafeEqual(a, c)) { failed(ip); return J(res, 403, { err: 'Неверный пароль' }); }
      return J(res, 200, { token: mkTok() });
    }
    if (!okTok((req.headers.authorization || '').replace(/^Bearer /, ''))) return J(res, 401, { err: 'Войди заново' });
    if (r === 'players') {
      const q = (u.searchParams.get('q') || '').toLowerCase(), on = u.searchParams.get('online') === '1';
      let l = Object.values(DB.players).filter(x => (!q || x.name.toLowerCase().includes(q) || x.id.startsWith(q)) && (!on || online.has(x.id)));
      l.sort((a, b) => (online.has(b.id) - online.has(a.id)) || (b.seen - a.seen));
      return J(res, 200, { total: Object.keys(DB.players).length, online: online.size, players: l.slice(0, 100).map(pub) });
    }
    if (req.method === 'POST') {
      const b = await body(req);
      if (r === 'give') {
        const pl = getP(b.id); if (!pl) return J(res, 404, { err: 'Игрок не найден' });
        const z = Math.max(-1e7, Math.min(1e7, Math.floor(+b.z || 0))), money = Math.max(0, Math.min(1e10, Math.floor(+b.money || 0)));
        const items = Array.isArray(b.items) ? b.items : [];
        if (z) giveZ(pl, z, 'выдал админ');
        if (money || items.length) pushGrant(pl, { money, items, msg: b.msg || '🎁 Подарок от админа' });
        logAdd('admin', 'выдал ' + pl.name + ': Z ' + z + ', ₽ ' + money + ', предметы ' + items.join(','));
        return J(res, 200, { ok: true, player: pub(pl) });
      }
      if (r === 'ban') { const pl = getP(b.id); if (!pl) return J(res, 404, { err: 'Игрок не найден' }); pl.ban = !!b.ban; if (pl.ban) { const c = online.get(pl.id); if (c) c.ws.close(4003, 'ban'); } logAdd('admin', (pl.ban ? 'бан ' : 'разбан ') + pl.name); save(); return J(res, 200, { ok: true }); }
      if (r === 'kick') { const c = online.get(b.id); if (c) c.ws.close(4004, 'kick'); return J(res, 200, { ok: true }); }
      if (r === 'broadcast') { const s = clean(b.s, 200); for (const id of online.keys()) sendTo(id, { t: 'say', s }); logAdd('admin', 'объявление: ' + s); return J(res, 200, { ok: true }); }
      if (r === 'shop') { const s = b.shop; if (!s || !Array.isArray(s.packs) || !Array.isArray(s.items)) return J(res, 400, { err: 'Неверный формат' });
        DB.shop = { packs: s.packs.slice(0, 20).map(x => ({ id: clean(x.id, 20), z: Math.max(1, Math.floor(+x.z || 1)), rub: Math.max(0, +x.rub || 0) })),
          items: s.items.slice(0, 60).map(x => ({ sku: clean(x.sku, 20), name: clean(x.name, 30), ic: clean(x.ic, 4), price: Math.max(1, Math.floor(+x.price || 1)), grant: { money: Math.max(0, Math.floor(+(x.grant || {}).money || 0)), items: ((x.grant || {}).items || []).slice(0, 10).map(i => clean(i, 40)) } })) };
        logAdd('admin', 'изменил магазин'); save(); return J(res, 200, { ok: true, shop: DB.shop }); }
      if (r === 'codes') { // создать промокоды на Z-Coin
        const z = Math.max(1, Math.min(1e6, Math.floor(+b.z || 0))), n = Math.max(1, Math.min(50, Math.floor(+b.count || 1))), out = [];
        for (let i = 0; i < n; i++) { const c = crypto.randomBytes(5).toString('hex').toUpperCase(); DB.codes[c] = { z, used: null, at: Date.now() }; out.push(c); }
        logAdd('admin', 'создал ' + n + ' промокод(ов) на ' + z + ' Z'); save(); return J(res, 200, { codes: out });
      }
      if (r === 'restore') { if (!b.db || typeof b.db.players !== 'object') return J(res, 400, { err: 'Неверный файл' }); b.db.secret = DB.secret; DB = Object.assign({ codes: {}, log: [] }, b.db); if (!DB.shop) DB.shop = DEFAULT_SHOP; logAdd('admin', 'восстановил копию'); save(); return J(res, 200, { ok: true }); }
    }
    if (r === 'codes') return J(res, 200, { codes: Object.entries(DB.codes).map(([c, v]) => ({ code: c, z: v.z, used: v.used, at: v.at })).sort((a, b) => b.at - a.at).slice(0, 200) });
    if (r === 'log') return J(res, 200, { log: DB.log.slice(-150).reverse() });
    if (r === 'backup') { cors(res); res.writeHead(200, { 'Content-Type': 'application/json', 'Content-Disposition': 'attachment; filename="zcp-backup.json"' }); return res.end(JSON.stringify(DB)); }
    return J(res, 404, { err: 'нет такого' });
  }
  const pick = (...a) => a.find(f => fs.existsSync(f)) || a[0];
  if (p === '/admin' || p === '/admin/') return file(res, pick(path.join(PUB, 'admin', 'index.html'), path.join(__dirname, 'admin.html')));
  if (p.startsWith('/admin/') && !p.includes('..')) return file(res, pick(path.join(PUB, p), path.join(__dirname, path.basename(p))));
  if (p === '/' || p === '/index.html') return file(res, pick(path.join(PUB, 'index.html'), path.join(__dirname, 'game.html')));
  res.writeHead(404); res.end('Не найдено');
});

/* ---------- WebSocket: аккаунт + комнаты ---------- */
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 4096 });
const rooms = new Map(); // room -> Set(id)
function leave(c) { if (!c.room) return; const s = rooms.get(c.room); if (s) { s.delete(c.id); for (const id of s) sendTo(id, { t: 'b', i: c.id.slice(0, 8) }); if (!s.size) rooms.delete(c.room); } c.room = null; }
wss.on('connection', (ws, req) => {
  const ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  let c = null; const lim = { n: 0, t: Date.now() };
  const kill = setTimeout(() => { if (!c) ws.close(4001, 'no hello'); }, 8000);
  ws.on('message', raw => {
    const now = Date.now(); if (now - lim.t > 1000) { lim.t = now; lim.n = 0; } if (++lim.n > 40) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; } if (!m || typeof m !== 'object') return;
    if (!c) {
      if (m.t !== 'hello') return;
      const id = clean(m.id, 32).replace(/[^a-f0-9]/gi, ''), tok = clean(m.tok, 64);
      if (id.length < 12 || tok.length < 16) return ws.close(4001, 'bad');
      let p = getP(id);
      if (!p) { if (Object.keys(DB.players).length > 50000) return ws.close(4005, 'full'); p = DB.players[id] = { id, th: sha(tok), name: 'Игрок', z: 0, ban: false, created: Date.now(), seen: Date.now(), pending: [] }; }
      else if (p.th !== sha(tok)) return ws.close(4002, 'token');
      if (p.ban) { ws.send(JSON.stringify({ t: 'err', s: 'Ты заблокирован' })); return ws.close(4003, 'ban'); }
      const old = online.get(id); if (old) { leave(old); old.ws.close(4006, 'dup'); }
      p.name = clean(m.name, 16) || p.name; p.seen = now;
      c = { id, ws, room: null }; online.set(id, c); clearTimeout(kill); save();
      ws.send(JSON.stringify({ t: 'welcome', z: p.z, shop: DB.shop, name: p.name })); for (const g of p.pending) ws.send(JSON.stringify({ t: 'grant', g }));
      return;
    }
    const p = getP(c.id);
    switch (m.t) {
      case 'join': { leave(c); const room = clean(m.room, 12).toUpperCase() || 'MAIN'; let s = rooms.get(room); if (!s) rooms.set(room, s = new Set()); if (s.size >= 32) return ws.send(JSON.stringify({ t: 'err', s: 'Комната полна' })); s.add(c.id); c.room = room; ws.send(JSON.stringify({ t: 'joined', room })); break; }
      case 'leave': leave(c); break;
      case 'h': case 'p': case 'c': case 'b': { if (!c.room) return; if (m.t === 'h') p.name = clean(m.n, 16) || p.name; m.i = c.id.slice(0, 8); const out = JSON.stringify(m); for (const id of rooms.get(c.room) || []) if (id !== c.id) { const o = online.get(id); if (o && o.ws.readyState === 1) o.ws.send(out); } if (m.t === 'b') leave(c); break; }
      case 'ack': { p.pending = p.pending.filter(g => g.id !== m.id); save(); break; }
      case 'buy': { const it = DB.shop.items.find(x => x.sku === m.sku); if (!it) return; if (p.z < it.price) return ws.send(JSON.stringify({ t: 'err', s: 'Не хватает Z-Coin' })); giveZ(p, -it.price, 'покупка ' + it.sku); pushGrant(p, Object.assign({ msg: '💎 Куплено: ' + it.name }, it.grant)); break; }
      case 'redeem': { if (throttle('c' + ip)) return ws.send(JSON.stringify({ t: 'err', s: 'Слишком много попыток' })); const code = clean(m.code, 20).toUpperCase().replace(/\s/g, ''), cd = DB.codes[code];
        if (!cd || cd.used) { failed('c' + ip); return ws.send(JSON.stringify({ t: 'err', s: 'Промокод неверный или уже использован' })); }
        cd.used = { by: p.name, id: p.id, at: Date.now() }; giveZ(p, cd.z, 'промокод ' + code); ws.send(JSON.stringify({ t: 'say', s: '💎 Промокод принят: +' + cd.z + ' Z-Coin' })); break; }
    }
  });
  ws.on('close', () => { clearTimeout(kill); if (c && online.get(c.id) && online.get(c.id).ws === ws) { leave(c); online.delete(c.id); const p = getP(c.id); if (p) { p.seen = Date.now(); save(); } } });
  ws.on('error', () => { });
});
setInterval(() => { for (const c of online.values()) { if (c.dead) { c.ws.terminate(); continue; } c.dead = true; try { c.ws.ping(); } catch (e) { } c.ws.once && c.ws.once('pong', () => { c.dead = false; }); } }, 30000);
server.listen(PORT, () => console.log('ZCP сервер запущен на порту ' + PORT + ' · админка: /admin'));
