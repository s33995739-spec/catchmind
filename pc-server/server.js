// 캐치마인드 PC 서버: 웹페이지를 보여 주고, 친구들 사이의 메시지를 중계합니다.
// 추가 설치 없이 Node.js만 있으면 실행됩니다. (node server.js)
'use strict';
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const os = require('os');
const { spawn, exec } = require('child_process');

const PORT = Number(process.env.PORT) || 3000;
const PUB = path.join(__dirname, 'public');
const MAXMSG = 2 * 1024 * 1024;
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.svg': 'image/svg+xml', '.ico': 'image/x-icon' };

/* ---------- 웹페이지 ---------- */
const server = http.createServer((req, res) => {
  let u = '/';
  try { u = decodeURIComponent((req.url || '/').split('?')[0]); } catch {}
  if (u.includes('\0')) { res.writeHead(400); return res.end(); } // 잘못된 주소로 서버가 꺼지지 않도록
  if (u === '/') u = '/index.html';
  const f = path.join(PUB, path.normalize(u));
  if (!f.startsWith(PUB)) { res.writeHead(403); return res.end(); }
  fs.readFile(f, (e, b) => {
    if (e) { res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' }); return res.end('없는 페이지예요'); }
    res.writeHead(200, { 'content-type': TYPES[path.extname(f)] || 'application/octet-stream', 'cache-control': 'no-cache' });
    res.end(b);
  });
});

/* ---------- WebSocket (직접 구현) ---------- */
function frame(op, payload) {
  const len = payload.length;
  let h;
  if (len < 126) { h = Buffer.alloc(2); h[1] = len; }
  else if (len < 65536) { h = Buffer.alloc(4); h[1] = 126; h.writeUInt16BE(len, 2); }
  else { h = Buffer.alloc(10); h[1] = 127; h.writeBigUInt64BE(BigInt(len), 2); }
  h[0] = 0x80 | op;
  return Buffer.concat([h, payload]);
}
const conns = new Set();
const rooms = new Map();

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if ((req.url || '').split('?')[0] !== '/ws' || !key) { sock.destroy(); return; }
  const acc = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  sock.setNoDelay(true);
  attach(sock);
});

function attach(sock) {
  const c = { id: crypto.randomBytes(8).toString('hex'), sock, rooms: new Set(), buf: Buffer.alloc(0), frag: [], alive: true };
  c.send = o => { if (!sock.destroyed) sock.write(frame(1, Buffer.from(JSON.stringify(o)))); };
  conns.add(c);
  c.send({ op: 'hello', id: c.id });
  sock.on('data', d => {
    c.buf = c.buf.length ? Buffer.concat([c.buf, d]) : d;
    for (;;) {
      const b = c.buf;
      if (b.length < 2) break;
      const fin = b[0] & 0x80, op = b[0] & 0x0f, masked = b[1] & 0x80;
      let len = b[1] & 0x7f, off = 2;
      if (len === 126) { if (b.length < 4) break; len = b.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (b.length < 10) break; const big = b.readBigUInt64BE(2); if (big > BigInt(MAXMSG)) { sock.destroy(); return; } len = Number(big); off = 10; }
      if (len > MAXMSG) { sock.destroy(); return; }
      const mOff = off;
      if (masked) off += 4;
      if (b.length < off + len) break;
      let p = b.subarray(off, off + len);
      if (masked) { const m = b.subarray(mOff, mOff + 4); p = Buffer.from(p); for (let i = 0; i < p.length; i++) p[i] ^= m[i & 3]; }
      c.buf = b.subarray(off + len);
      if (op === 8) { try { sock.end(frame(8, Buffer.alloc(0))); } catch {} return; }
      if (op === 9) { sock.write(frame(10, p)); continue; }
      if (op === 10) { c.alive = true; continue; }
      if (op === 0 || op === 1 || op === 2) {
        c.frag.push(p);
        if (fin) { const s = Buffer.concat(c.frag).toString('utf8'); c.frag = []; handle(c, s); }
      }
    }
  });
  const gone = () => { if (!conns.has(c)) return; conns.delete(c); for (const r of [...c.rooms]) leave(c, r); };
  sock.on('close', gone);
  sock.on('error', gone);
}

/* ---------- 방 중계: join / leave / send ---------- */
function handle(c, s) {
  let m;
  try { m = JSON.parse(s); } catch { return; }
  if (!m || typeof m !== 'object') return;
  const room = typeof m.room === 'string' ? m.room.slice(0, 120) : '';
  if (!room) return;
  if (m.op === 'join') {
    if (c.rooms.has(room)) return;
    let set = rooms.get(room);
    if (!set) { set = new Set(); rooms.set(room, set); }
    c.send({ op: 'peers', room, ids: [...set].map(x => x.id) });
    for (const x of set) x.send({ op: 'pjoin', room, id: c.id });
    set.add(c); c.rooms.add(room);
  } else if (m.op === 'leave') {
    leave(c, room);
  } else if (m.op === 'send') {
    const set = rooms.get(room);
    if (!set || !c.rooms.has(room)) return;
    const to = m.to == null ? null : new Set(Array.isArray(m.to) ? m.to : [m.to]);
    const fr = frame(1, Buffer.from(JSON.stringify({ op: 'msg', room, ns: String(m.ns || '').slice(0, 20), d: m.d, from: c.id })));
    for (const x of set) if (x !== c && (!to || to.has(x.id)) && !x.sock.destroyed) x.sock.write(fr);
  }
}
function leave(c, room) {
  const set = rooms.get(room);
  c.rooms.delete(room);
  if (!set || !set.delete(c)) return;
  for (const x of set) x.send({ op: 'pleave', room, id: c.id });
  if (!set.size) rooms.delete(room);
}
// 연결 유지 확인 (터널이 조용한 연결을 끊지 않도록)
setInterval(() => {
  for (const c of conns) {
    if (!c.alive) { c.sock.destroy(); continue; }
    c.alive = false;
    try { c.sock.write(frame(9, Buffer.alloc(0))); } catch {}
  }
}, 25000);

/* ---------- 외부 주소 (Cloudflare 무료 터널) ---------- */
function lanIPs() {
  const out = [];
  for (const list of Object.values(os.networkInterfaces())) for (const a of list || []) if (a.family === 'IPv4' && !a.internal) out.push(a.address);
  return out;
}
function banner(url) {
  const line = '='.repeat(60);
  console.log('\n' + line);
  if (url) {
    console.log('  친구들에게 보낼 주소 (클립보드에 복사했어요):\n');
    console.log('     ' + url + '\n');
    console.log('  * 주소가 열리기까지 10~30초쯤 걸릴 수 있어요.');
    console.log('  * 서버를 끄고 다시 켜면 주소가 바뀌어요.');
  } else {
    console.log('  외부 주소를 만들지 못했어요. 같은 와이파이의 친구만 들어올 수 있어요:');
    for (const ip of lanIPs()) console.log('     http://' + ip + ':' + PORT);
  }
  console.log('\n  내 컴퓨터에서 바로 열기: http://localhost:' + PORT);
  console.log('  게임하는 동안 이 창을 닫지 마세요. 끝내려면 이 창을 닫으면 돼요.');
  console.log(line + '\n');
  if (url && process.platform === 'win32') { try { const p = spawn('clip'); p.stdin.end(url); } catch {} }
  else if (url && process.platform === 'darwin') { try { const p = spawn('pbcopy'); p.stdin.end(url); } catch {} }
}
function download(url, dest, depth = 0) {
  return new Promise((resolve, reject) => {
    if (depth > 6) return reject(new Error('redirects'));
    https.get(url, { headers: { 'user-agent': 'catchmind-server' } }, res => {
      if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location) { res.resume(); return resolve(download(new URL(res.headers.location, url).toString(), dest, depth + 1)); }
      if (res.statusCode !== 200) { res.resume(); return reject(new Error('HTTP ' + res.statusCode)); }
      const total = Number(res.headers['content-length']) || 0;
      let got = 0, last = 0;
      const tmp = dest + '.part', out = fs.createWriteStream(tmp);
      res.on('data', ch => { got += ch.length; const pct = total ? Math.floor(got / total * 100) : 0; if (pct >= last + 10) { last = pct; process.stdout.write(`  받는 중… ${pct}%\r`); } });
      res.pipe(out);
      out.on('finish', () => out.close(() => { fs.renameSync(tmp, dest); console.log('  받기 완료        '); resolve(); }));
      out.on('error', reject);
    }).on('error', reject);
  });
}
function which(cmd) {
  const exts = process.platform === 'win32' ? ['.exe', ''] : [''];
  for (const dir of (process.env.PATH || '').split(path.delimiter)) for (const e of exts) {
    const f = path.join(dir, cmd + e);
    try { if (fs.statSync(f).isFile()) return f; } catch {}
  }
  return null;
}
async function startTunnel() {
  if (process.env.NO_TUNNEL) return banner(null);
  let exe = which('cloudflared');
  if (!exe && process.platform === 'win32') {
    exe = path.join(__dirname, 'cloudflared.exe');
    if (!fs.existsSync(exe)) {
      console.log('처음 한 번만 터널 프로그램(cloudflared, 약 60MB)을 받을게요…');
      const arch = process.arch === 'arm64' ? 'arm64' : process.arch === 'ia32' ? '386' : 'amd64';
      try { await download(`https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-windows-${arch}.exe`, exe); }
      catch (e) { console.log('  터널 프로그램을 받지 못했어요: ' + e.message); return banner(null); }
    }
  }
  if (!exe) { console.log('cloudflared가 없어서 외부 주소는 만들지 않았어요. (맥: brew install cloudflared)'); return banner(null); }
  console.log('외부 주소를 만드는 중…');
  const p = spawn(exe, ['tunnel', '--no-autoupdate', '--url', `http://localhost:${PORT}`], { windowsHide: true });
  let shown = false;
  const onOut = d => { const u = (String(d).match(/https:\/\/[a-z0-9-]+\.trycloudflare\.com/g) || []).find(x => x !== 'https://api.trycloudflare.com'); if (u && !shown) { shown = true; banner(u); } };
  p.stdout.on('data', onOut);
  p.stderr.on('data', onOut);
  p.on('exit', code => { if (!shown) { console.log('터널이 멈췄어요 (코드 ' + code + ').'); banner(null); } else console.log('외부 주소 연결이 끊겼어요. 서버를 다시 켜 주세요.'); });
  setTimeout(() => { if (!shown) { console.log('외부 주소가 늦어지고 있어요. 조금만 더 기다려 주세요…'); } }, 20000);
  const stop = () => { try { p.kill(); } catch {} process.exit(0); };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
  process.on('exit', () => { try { p.kill(); } catch {} });
}

server.on('error', e => {
  if (e.code === 'EADDRINUSE') console.log(`${PORT}번 포트를 이미 다른 프로그램이 쓰고 있어요. 이미 서버 창이 열려 있지 않은지 확인해 주세요.`);
  else console.log('서버 오류: ' + e.message);
  process.exit(1);
});
server.listen(PORT, () => {
  console.log(`캐치마인드 서버가 켜졌어요 (포트 ${PORT}).`);
  if (process.platform === 'win32' && !process.env.NO_OPEN) exec(`start "" "http://localhost:${PORT}"`);
  startTunnel();
});
