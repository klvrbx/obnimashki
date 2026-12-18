// Сервер приложения «Обнимашки» для двоих.
// Без внешних зависимостей: работает на любом Node.js >= 18 (локально и на бесплатном хостинге Render).
'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');

const PORT = process.env.PORT || 3000;
const DATA_FILE = path.join(__dirname, 'data.json');

// ---------- хранение пар ----------
// pairs[КОД] = { fromBoy, fromGirl, lastFrom, lastAt }
let pairs = {};
try {
  const raw = fs.readFileSync(DATA_FILE, 'utf8');
  const parsed = JSON.parse(raw);
  if (parsed && typeof parsed === 'object' && parsed.pairs && typeof parsed.pairs === 'object') {
    pairs = parsed.pairs;
  }
} catch (e) { /* файла пока нет — начнём с чистого листа */ }

let saveTimer = null;
function save() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(function () {
    try {
      fs.writeFileSync(DATA_FILE, JSON.stringify({ pairs: pairs }, null, 2));
    } catch (e) {
      console.error('Не удалось сохранить данные:', e.message);
    }
  }, 50);
}

function normPair(code) {
  if (typeof code !== 'string') return 'DEFAULT';
  const c = code.trim().toUpperCase().replace(/[^A-Z0-9_-]/g, '');
  return (c.length >= 4 && c.length <= 12) ? c : 'DEFAULT';
}

function getPair(code) {
  const key = normPair(code);
  if (!pairs[key]) {
    pairs[key] = { fromBoy: 0, fromGirl: 0, lastFrom: null, lastAt: 0 };
  }
  return { key: key, state: pairs[key] };
}

function publicState(s) {
  const fromBoy = s.fromBoy | 0;
  const fromGirl = s.fromGirl | 0;
  return {
    fromBoy: fromBoy,
    fromGirl: fromGirl,
    total: fromBoy + fromGirl,
    lastFrom: s.lastFrom || null,
    lastAt: s.lastAt || 0
  };
}

// ---------- SSE: живой канал на каждую пару ----------
const clients = new Map(); // pairKey -> Set<res>

function broadcast(pairKey, msg) {
  const set = clients.get(pairKey);
  if (!set) return;
  const line = 'data: ' + JSON.stringify(msg) + '\n\n';
  set.forEach(function (res) {
    try { res.write(line); } catch (e) { /* клиент отключился */ }
  });
}

// ---------- помощники ----------
function sendJson(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body)
  });
  res.end(body);
}

function readBody(req, cb) {
  let size = 0;
  const chunks = [];
  req.on('data', function (chunk) {
    size += chunk.length;
    if (size > 16384) { req.destroy(); return; }
    chunks.push(chunk);
  });
  req.on('end', function () {
    try {
      cb(JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}'));
    } catch (e) {
      cb({});
    }
  });
  req.on('error', function () { cb({}); });
}

// ---------- сервер ----------
const server = http.createServer(function (req, res) {
  let url;
  try {
    url = new URL(req.url, 'http://localhost');
  } catch (e) {
    res.writeHead(400); res.end('Bad URL'); return;
  }
  const pathname = url.pathname;

  // --- API ---
  if (pathname === '/api/health') {
    sendJson(res, 200, { ok: true });
    return;
  }

  if (pathname === '/api/state' && req.method === 'GET') {
    const got = getPair(url.searchParams.get('pair'));
    sendJson(res, 200, { ok: true, state: publicState(got.state) });
    return;
  }

  if (pathname === '/api/events' && req.method === 'GET') {
    const got = getPair(url.searchParams.get('pair'));
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no'
    });
    res.write('data: ' + JSON.stringify({ type: 'state', state: publicState(got.state) }) + '\n\n');
    if (!clients.has(got.key)) clients.set(got.key, new Set());
    clients.get(got.key).add(res);
    const ping = setInterval(function () {
      try { res.write(': ping\n\n'); } catch (e) { /* noop */ }
    }, 25000);
    req.on('close', function () {
      clearInterval(ping);
      const set = clients.get(got.key);
      if (set) {
        set.delete(res);
        if (set.size === 0) clients.delete(got.key);
      }
    });
    return;
  }

  if (pathname === '/api/hug' && req.method === 'POST') {
    readBody(req, function (body) {
      if (body.from !== 'boy' && body.from !== 'girl') {
        sendJson(res, 400, { ok: false, error: 'from must be boy or girl' });
        return;
      }
      const got = getPair(body.pair);
      if (body.from === 'boy') got.state.fromBoy = (got.state.fromBoy | 0) + 1;
      else got.state.fromGirl = (got.state.fromGirl | 0) + 1;
      got.state.lastFrom = body.from;
      got.state.lastAt = Date.now();
      save();
      const pub = publicState(got.state);
      broadcast(got.key, {
        type: 'hug',
        from: body.from,
        clientId: typeof body.clientId === 'string' ? body.clientId : null,
        state: pub,
        at: got.state.lastAt
      });
      sendJson(res, 200, { ok: true, state: pub });
    });
    return;
  }

  if (pathname === '/api/reset' && req.method === 'POST') {
    readBody(req, function (body) {
      const got = getPair(body.pair);
      got.state.fromBoy = 0;
      got.state.fromGirl = 0;
      got.state.lastFrom = null;
      got.state.lastAt = Date.now();
      save();
      const pub = publicState(got.state);
      broadcast(got.key, {
        type: 'reset',
        clientId: typeof body.clientId === 'string' ? body.clientId : null,
        state: pub
      });
      sendJson(res, 200, { ok: true, state: pub });
    });
    return;
  }

  // --- статика: отдаём только главную страницу приложения ---
  if (req.method === 'GET' && (pathname === '/' || pathname === '/index.html')) {
    fs.readFile(path.join(__dirname, 'index.html'), function (err, data) {
      if (err) {
        res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('index.html не найден рядом с server.js');
        return;
      }
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Content-Length': data.length,
        'Cache-Control': 'no-cache'
      });
      res.end(data);
    });
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Не найдено');
});

server.listen(PORT, '0.0.0.0', function () {
  console.log('Сервер «Обнимашки» запущен: http://localhost:' + PORT);
  const nets = os.networkInterfaces();
  Object.keys(nets).forEach(function (name) {
    (nets[name] || []).forEach(function (net) {
      if (net.family === 'IPv4' && !net.internal) {
        console.log('С телефона по тому же Wi-Fi: http://' + net.address + ':' + PORT);
      }
    });
  });
});
