// 协议级测试客户端：直接说 Tinode JSON/WebSocket，不经过网页 SDK。Node 24 自带 WebSocket，无第三方依赖。
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';

export const API_KEY = 'AQEAAAABAAD_rAp4DJh05a1HAwFT3A6K';
export const sleep = ms => new Promise(r => setTimeout(r, ms));
export const cmid = () => randomUUID();
export const CMID = 'x-im-cmid';

export async function until(fn, ms = 8000, what = 'condition') {
  const end = Date.now() + ms;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) throw new Error('timeout waiting for ' + what);
    await sleep(50);
  }
}

export class Client {
  constructor(base = process.env.BASE || 'http://127.0.0.1:6060', name = '?') {
    this.base = base; this.name = name; this.n = 0;
    this.pending = new Map(); this.data = []; this.pres = []; this.info = []; this.meta = [];
    this.dropAck = () => false; // 返回 true 时丢弃该确认，模拟“服务器已保存但确认丢失”
    this.closed = false;
  }
  async connect() {
    this.ws = new WebSocket(this.base.replace(/^http/, 'ws') + '/v0/channels?apikey=' + API_KEY);
    this.ws.onmessage = e => this.#recv(JSON.parse(e.data));
    this.ws.onclose = () => { this.closed = true; for (const p of this.pending.values()) p.rej(new Error('closed')); this.pending.clear(); };
    await new Promise((ok, no) => { this.ws.onopen = ok; this.ws.onerror = () => no(new Error('ws connect failed ' + this.base)); });
    return this.req('hi', { ver: '0.25', ua: 'lab-test/1.0', lang: 'zh' });
  }
  #recv(m) {
    if (m.ctrl) {
      if (m.ctrl.id && this.dropAck(m.ctrl)) return;
      const p = this.pending.get(m.ctrl.id);
      if (p) { this.pending.delete(m.ctrl.id); p.ok(m.ctrl); }
    } else if (m.data) this.data.push(m.data);
    else if (m.pres) this.pres.push(m.pres);
    else if (m.info) this.info.push(m.info);
    else if (m.meta) { this.meta.push(m.meta); const p = this.pending.get(m.meta.id); if (p) { this.pending.delete(m.meta.id); p.ok(m.meta); } }
  }
  // 返回原始 ctrl（含错误码），不因 4xx/5xx 抛错；超时才抛错。
  req(kind, body = {}, timeout = 5000, extra) {
    const id = `${this.name}-${++this.n}`;
    return new Promise((ok, no) => {
      const t = setTimeout(() => { this.pending.delete(id); no(new Error('ack timeout ' + id)); }, timeout);
      this.pending.set(id, { ok: v => { clearTimeout(t); ok(v); }, rej: e => { clearTimeout(t); no(e); } });
      this.ws.send(JSON.stringify({ [kind]: { id, ...body }, ...(extra && { extra }) }));
    });
  }
  async login(user, pass = user + '123') {
    const c = await this.req('login', { scheme: 'basic', secret: Buffer.from(`${user}:${pass}`).toString('base64') });
    if (c.code !== 200) throw new Error('login failed ' + JSON.stringify(c));
    this.uid = c.params.user; this.token = c.params.token; return this;
  }
  sub(topic, extra = {}) { return this.req('sub', { topic, ...extra }); }
  leave(topic, unsub = false) { return this.req('leave', { topic, unsub }); }
  pub(topic, content, head, timeout) { return this.req('pub', { topic, noecho: false, content, ...(head ? { head } : {}) }, timeout); }
  note(topic, what, seq) { this.ws.send(JSON.stringify({ note: { topic, what, seq } })); }
  async history(topic, q = {}) {
    const from = this.data.length;
    const c = await this.req('get', { topic, what: 'data', data: { limit: 1000, ...q } }, 15000);
    // 集群中跨节点回复可能乱序：ctrl 先于部分 data 到达，按 count 等齐。
    const got = () => { const m = new Map(); for (const d of this.data.slice(from)) if (d.topic === topic) m.set(d.seq, d); return [...m.values()]; };
    const want = c.params?.count || 0;
    await until(() => got().length >= want, 5000, `history ${topic} ${want}`);
    return got();
  }
  close() { this.ws?.close(); }
}

export async function user(name, base) {
  const c = new Client(base, name); await c.connect(); return c.login(name);
}
// 建群并让其他成员加入，返回群名
export async function group(owner, members, fn = '测试群') {
  const c = await owner.sub('new' + randomUUID().slice(0, 8), { set: { desc: { public: { fn } } } });
  if (c.code >= 300) throw new Error('group ' + JSON.stringify(c));
  for (const m of members) {
    const r = await owner.req('set', { topic: c.topic, sub: { user: m.uid, mode: 'JRWPS' } });
    if (r.code >= 300) throw new Error('invite ' + JSON.stringify(r));
    const s = await m.sub(c.topic);
    if (s.code >= 300) throw new Error('join ' + JSON.stringify(s));
  }
  return c.topic;
}
export function sql(q, project = process.env.PROJECT || 'tinode-lab-mod') {
  return execFileSync('docker', ['exec', `${project}-db-1`, 'mysql', '-uroot', '-ptinode-local', '-N', '-B', 'tinode', '-e', q],
    { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim();
}
