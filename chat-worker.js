const ROOM_RX = /^[A-Za-z0-9_-]{2,32}$/;
const MAX_TEXT = 1000;
const MAX_NAME = 24;
const MAX_TITLE = 40;
const KEEP = 200;

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Allow-Headers': '*'
};

const hex = buf => [...new Uint8Array(buf)].map(b => b.toString(16).padStart(2, '0')).join('');

const sha = async text => hex(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text)));

const AV_RX = /^data:image\/(jpeg|png|webp);base64,[A-Za-z0-9+\/=]+$/;
const MAX_AV = 4200;
const MAX_AVS = 20;

const okAv = v => {
  if (v == null) return undefined;
  if (v === '') return '';
  if (typeof v !== 'string' || v.length > MAX_AV || !AV_RX.test(v)) return null;
  return v;
};

const clean = (v, n) => String(v == null ? '' : v).replace(/[\u0000-\u001f\u007f]/g, ' ').trim().slice(0, n);

export default {
  async fetch(request, env) {
    if (request.method === 'OPTIONS') return new Response(null, { headers: CORS });
    const url = new URL(request.url);
    if (url.pathname.startsWith('/dir/')) {
      const dir = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName('dir:main'));
      return dir.fetch(request);
    }
    const m = url.pathname.match(/^\/room\/([^/]+)$/);
    if (!m) return new Response('NEXUS chat server', { headers: CORS });
    let id = '';
    try {
      id = decodeURIComponent(m[1]);
    } catch (e) {
      return new Response('bad room', { status: 400, headers: CORS });
    }
    if (!ROOM_RX.test(id)) return new Response('bad room', { status: 400, headers: CORS });
    if (request.headers.get('Upgrade') !== 'websocket') {
      return new Response('websocket required', { status: 426, headers: CORS });
    }
    const stub = env.CHAT_ROOM.get(env.CHAT_ROOM.idFromName(id));
    return stub.fetch(request);
  }
};

export class ChatRoom {
  constructor(state) {
    this.state = state;
    this.sessions = new Set();
    this.meta = null;
    this.msgs = null;
    this.avs = null;
    this.timer = 0;
    this.fails = [];
    this.rid = '';
    this.hits = new Map();
  }

  async load() {
    if (this.msgs) return;
    this.meta = (await this.state.storage.get('meta')) || null;
    this.msgs = (await this.state.storage.get('msgs')) || [];
    this.avs = (await this.state.storage.get('avs')) || {};
  }

  persistSoon() {
    if (this.timer) return;
    this.timer = setTimeout(async () => {
      this.timer = 0;
      try {
        await this.state.storage.put('msgs', this.msgs);
      } catch (e) {}
    }, 1500);
  }

  async setAv(uid, av) {
    delete this.avs[uid];
    if (av) this.avs[uid] = av;
    const keys = Object.keys(this.avs);
    while (keys.length > MAX_AVS) delete this.avs[keys.shift()];
    await this.state.storage.put('avs', this.avs);
  }

  async fetch(request) {
    const u = new URL(request.url);
    if (u.pathname.startsWith('/dir/')) return this.dir(request, u);
    const m = u.pathname.match(/^\/room\/([^/]+)$/);
    try {
      this.rid = m ? decodeURIComponent(m[1]) : '';
    } catch (e) {
      this.rid = '';
    }
    await this.load();
    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    server.accept();
    this.attach(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  attach(ws) {
    const s = { ws, ok: false, name: '', uid: '', cid: '', last: 0 };
    this.sessions.add(s);
    ws.addEventListener('message', ev => {
      this.onMessage(s, ev.data).catch(() => {});
    });
    const gone = () => {
      if (!this.sessions.delete(s)) return;
      if (s.ok) {
        this.send_all({ t: 'sys', k: 'leave', name: s.name, uid: s.uid });
        this.send_all({ t: 'online', n: this.count(), list: this.list() });
      }
    };
    ws.addEventListener('close', gone);
    ws.addEventListener('error', gone);
    return s;
  }

  list() {
    const seen = new Set();
    const out = [];
    for (const s of this.sessions) {
      if (!s.ok || seen.has(s.uid)) continue;
      seen.add(s.uid);
      out.push({ uid: s.uid, name: s.name });
    }
    return out;
  }

  count() {
    let n = 0;
    for (const s of this.sessions) if (s.ok) n++;
    return n;
  }

  send(s, obj) {
    try {
      s.ws.send(JSON.stringify(obj));
    } catch (e) {}
  }

  send_all(obj) {
    const data = JSON.stringify(obj);
    for (const s of this.sessions) {
      if (!s.ok) continue;
      try {
        s.ws.send(data);
      } catch (e) {}
    }
  }

  fail(s, code, close) {
    this.send(s, { t: 'err', code });
    if (close) {
      try {
        s.ws.close(1000, code);
      } catch (e) {}
    }
  }

  async dir(request, u) {
    const J = (o, status) => new Response(JSON.stringify(o), {
      status: status || 200,
      headers: { ...CORS, 'Content-Type': 'application/json' }
    });
    const ip = request.headers.get('cf-connecting-ip') || 'x';
    const now = Date.now();
    const hits = (this.hits.get(ip) || []).filter(t => now - t < 60000);
    hits.push(now);
    this.hits.set(ip, hits);
    if (this.hits.size > 500) this.hits.clear();
    if (hits.length > 60) return J({ ok: false, error: 'locked' }, 429);
    const st = this.state.storage;
    const path = u.pathname;
    if (request.method === 'GET' && path === '/dir/search') {
      const q = clean(u.searchParams.get('q'), 21).toLowerCase().replace(/^@/, '');
      if (!/^[a-z0-9_]{2,20}$/.test(q)) return J({ ok: true, users: [] });
      const rows = await st.list({ prefix: 'u:' + q, limit: 10 });
      const users = [];
      for (const [k, v] of rows) users.push({ username: k.slice(2), name: v.name, pid: v.pid });
      return J({ ok: true, users });
    }
    if (request.method !== 'POST') return J({ ok: false, error: 'bad_request' }, 405);
    let d;
    try {
      d = await request.json();
    } catch (e) {
      return J({ ok: false, error: 'bad_request' }, 400);
    }
    const cid = clean(d && d.cid, 64);
    if (cid.length < 8) return J({ ok: false, error: 'bad_request' }, 400);
    const pid = (await sha('p:' + cid)).slice(0, 32);
    if (path === '/dir/register') {
      const un = clean(d.username, 20).toLowerCase();
      if (!/^[a-z0-9_]{3,20}$/.test(un)) return J({ ok: false, error: 'bad_username' });
      const name = clean(d.name, MAX_NAME) || un;
      const owner = await st.get('u:' + un);
      if (owner && owner.pid !== pid) return J({ ok: false, error: 'taken' });
      const prev = await st.get('p:' + pid);
      if (prev && prev !== un) await st.delete('u:' + prev);
      await st.put('u:' + un, { pid, name, at: now });
      await st.put('p:' + pid, un);
      return J({ ok: true, username: un, pid });
    }
    if (path === '/dir/invite') {
      const to = clean(d.to, 40);
      if (!/^[0-9a-f]{32}$/.test(to) || to === pid) return J({ ok: false, error: 'bad_request' });
      const un = await st.get('p:' + pid);
      if (!un) return J({ ok: false, error: 'need_username' });
      if (!(await st.get('p:' + to))) return J({ ok: false, error: 'not_found' });
      const me = await st.get('u:' + un);
      let box = ((await st.get('i:' + to)) || []).filter(x => x.from !== pid);
      box.push({ from: pid, username: un, name: me ? me.name : un, at: now });
      if (box.length > 30) box = box.slice(-30);
      await st.put('i:' + to, box);
      return J({ ok: true });
    }
    if (path === '/dir/inbox') {
      const box = (await st.get('i:' + pid)) || [];
      if (box.length) await st.delete('i:' + pid);
      return J({ ok: true, invites: box });
    }
    return J({ ok: false, error: 'bad_request' }, 404);
  }

  async onMessage(s, raw) {
    let d;
    try {
      d = JSON.parse(raw);
    } catch (e) {
      return;
    }
    if (!d || typeof d !== 'object') return;
    if (!s.ok) {
      if (d.t === 'join') await this.join(s, d);
      return;
    }
    if (d.t === 'msg') return this.chat(s, d);
    if (d.t === 'cfg') return this.config(s, d);
    if (d.t === 'clear') return this.clear(s);
    if (d.t === 'rcpt') return this.rcpt(s, d);
    if (d.t === 'prof') return this.prof(s, d);
    if (d.t === 'destroy') return this.destroy(s);
  }

  async join(s, d) {
    const now = Date.now();
    this.fails = this.fails.filter(t => now - t < 60000);
    if (this.fails.length >= 6) return this.fail(s, 'locked', true);
    const name = clean(d.name, MAX_NAME) || 'Guest';
    const cid = clean(d.cid, 64);
    if (cid.length < 8) return this.fail(s, 'bad_request', true);
    const pw = String(d.pw == null ? '' : d.pw).slice(0, 64);
    const isDm = this.rid.startsWith('dm-');
    if (isDm) {
      const peer = clean(d.dm, 40);
      if (!/^[0-9a-f]{32}$/.test(peer)) return this.fail(s, 'forbidden', true);
      const me = (await sha('p:' + cid)).slice(0, 32);
      const want = 'dm-' + (await sha('dm:' + [me, peer].sort().join(':'))).slice(0, 28);
      if (me === peer || want !== this.rid) return this.fail(s, 'forbidden', true);
      if (!this.meta) {
        this.meta = { title: '', salt: '', pw: '', owner: '', dm: true, at: now };
        await this.state.storage.put('meta', this.meta);
      }
    } else if (d.create) {
      if (this.meta) return this.fail(s, 'exists', true);
      const salt = hex(crypto.getRandomValues(new Uint8Array(8)));
      this.meta = {
        title: clean(d.title, MAX_TITLE),
        salt,
        pw: pw ? await sha(salt + ':' + pw) : '',
        owner: await sha('o:' + cid),
        at: now
      };
      await this.state.storage.put('meta', this.meta);
    } else {
      if (!this.meta) return this.fail(s, 'not_found', true);
      if (this.meta.pw) {
        const h = await sha(this.meta.salt + ':' + pw);
        if (h !== this.meta.pw) {
          this.fails.push(now);
          return this.fail(s, 'bad_password', true);
        }
      }
    }
    s.name = name;
    s.cid = cid;
    s.uid = (await sha('u:' + cid)).slice(0, 10);
    const av = okAv(d.av);
    if (av !== undefined && av !== null) await this.setAv(s.uid, av);
    s.ok = true;
    const mine = (await sha('o:' + cid)) === this.meta.owner;
    s.owner = mine;
    this.send(s, {
      t: 'ready',
      title: this.meta.title,
      hasPw: !!this.meta.pw,
      owner: mine,
      dm: !!this.meta.dm,
      uid: s.uid,
      online: this.count(),
      list: this.list(),
      avs: this.avs,
      history: this.msgs
    });
    this.send_all({ t: 'sys', k: 'join', name: s.name, uid: s.uid });
    this.send_all({ t: 'prof', uid: s.uid, name: s.name, av: this.avs[s.uid] || '' });
    this.send_all({ t: 'online', n: this.count(), list: this.list() });
  }

  async chat(s, d) {
    const now = Date.now();
    if (now - s.last < 300) return;
    s.last = now;
    const text = String(d.text == null ? '' : d.text).replace(/\r/g, '').trim().slice(0, MAX_TEXT);
    if (!text) return;
    const msg = { id: now.toString(36) + Math.random().toString(36).slice(2, 6), uid: s.uid, name: s.name, text, ts: now, d: [], r: [], ref: clean(d.ref, 16) };
    this.msgs.push(msg);
    if (this.msgs.length > KEEP) this.msgs.splice(0, this.msgs.length - KEEP);
    await this.state.storage.put('msgs', this.msgs);
    this.send_all({ t: 'msg', m: msg });
  }

  rcpt(s, d) {
    if (d.k !== 'd' && d.k !== 'r') return;
    const want = new Set((Array.isArray(d.ids) ? d.ids.slice(0, 200) : []).map(x => String(x)));
    const out = [];
    for (let i = this.msgs.length - 1; i >= 0 && want.size; i--) {
      const m = this.msgs[i];
      if (!want.has(m.id)) continue;
      want.delete(m.id);
      if (m.uid === s.uid) continue;
      if (!m.d) m.d = [];
      if (!m.r) m.r = [];
      let changed = false;
      if (!m.d.includes(s.uid)) {
        m.d.push(s.uid);
        changed = true;
      }
      if (d.k === 'r' && !m.r.includes(s.uid)) {
        m.r.push(s.uid);
        changed = true;
      }
      if (changed) out.push([m.id, m.d.length, m.r.length]);
    }
    if (!out.length) return;
    this.send_all({ t: 'st', s: out });
    this.persistSoon();
  }

  async prof(s, d) {
    const name = clean(d.name, MAX_NAME);
    if (name) s.name = name;
    const av = okAv(d.av);
    if (av !== undefined && av !== null) await this.setAv(s.uid, av);
    this.send_all({ t: 'prof', uid: s.uid, name: s.name, av: this.avs[s.uid] || '' });
    this.send_all({ t: 'online', n: this.count(), list: this.list() });
  }

  async config(s, d) {
    if (!s.owner) return this.fail(s, 'forbidden', false);
    if (typeof d.title === 'string') this.meta.title = clean(d.title, MAX_TITLE);
    if (typeof d.pw === 'string') {
      const pw = d.pw.slice(0, 64);
      this.meta.pw = pw ? await sha(this.meta.salt + ':' + pw) : '';
    }
    await this.state.storage.put('meta', this.meta);
    this.send_all({ t: 'meta', title: this.meta.title, hasPw: !!this.meta.pw });
  }

  async clear(s) {
    if (!s.owner) return this.fail(s, 'forbidden', false);
    this.msgs = [];
    await this.state.storage.put('msgs', this.msgs);
    this.send_all({ t: 'cleared' });
  }

  async destroy(s) {
    if (!s.owner) return this.fail(s, 'forbidden', false);
    clearTimeout(this.timer);
    this.timer = 0;
    this.send_all({ t: 'destroyed' });
    for (const x of [...this.sessions]) {
      try {
        x.ws.close(1000, 'destroyed');
      } catch (e) {}
    }
    this.sessions.clear();
    this.meta = null;
    this.msgs = [];
    this.avs = {};
    await this.state.storage.deleteAll();
  }
}
