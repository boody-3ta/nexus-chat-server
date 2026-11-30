const ROOM_RX = /^[A-Za-z0-9_-]{2,32}$/;
const MAX_TEXT = 1000;
const MAX_NAME = 24;
const MAX_TITLE = 40;
const KEEP = 200;

const CORS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Methods': 'GET, OPTIONS',
  'Access-Control-Allow-Headers': '*'
};

const hex = buf => [...new Uint8Array(buf)].map(b => b.toString(16).padStart(2, '0')).join('');

const sha = async text => hex(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text)));

const clean = (v, n) => String(v == null ? '' : v).replace(/[\u0000-\u001f\u007f]/g, ' ').trim().slice(0, n);

export default {
  async fetch(request, env) {
    if (request.method === 'OPTIONS') return new Response(null, { headers: CORS });
    const url = new URL(request.url);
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
    this.fails = [];
  }

  async load() {
    if (this.msgs) return;
    this.meta = (await this.state.storage.get('meta')) || null;
    this.msgs = (await this.state.storage.get('msgs')) || [];
  }

  async fetch() {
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
        this.send_all({ t: 'sys', k: 'leave', name: s.name });
        this.send_all({ t: 'online', n: this.count() });
      }
    };
    ws.addEventListener('close', gone);
    ws.addEventListener('error', gone);
    return s;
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
    if (d.create) {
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
    s.ok = true;
    const mine = (await sha('o:' + cid)) === this.meta.owner;
    s.owner = mine;
    this.send(s, {
      t: 'ready',
      title: this.meta.title,
      hasPw: !!this.meta.pw,
      owner: mine,
      uid: s.uid,
      online: this.count(),
      history: this.msgs
    });
    this.send_all({ t: 'sys', k: 'join', name: s.name });
    this.send_all({ t: 'online', n: this.count() });
  }

  async chat(s, d) {
    const now = Date.now();
    if (now - s.last < 300) return;
    s.last = now;
    const text = String(d.text == null ? '' : d.text).replace(/\r/g, '').trim().slice(0, MAX_TEXT);
    if (!text) return;
    const msg = { id: now.toString(36) + Math.random().toString(36).slice(2, 6), uid: s.uid, name: s.name, text, ts: now };
    this.msgs.push(msg);
    if (this.msgs.length > KEEP) this.msgs.splice(0, this.msgs.length - KEEP);
    await this.state.storage.put('msgs', this.msgs);
    this.send_all({ t: 'msg', m: msg });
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
    this.send_all({ t: 'destroyed' });
    for (const x of [...this.sessions]) {
      try {
        x.ws.close(1000, 'destroyed');
      } catch (e) {}
    }
    this.sessions.clear();
    this.meta = null;
    this.msgs = [];
    await this.state.storage.deleteAll();
  }
}
