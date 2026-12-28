// Sample upgrade and write availability independently during changes to tinode-0.
import {execFileSync} from 'node:child_process';
import {randomBytes} from 'node:crypto';
import {appendFileSync} from 'node:fs';
import http from 'node:http';
import {API_KEY, CMID, cmid, sleep} from './lib/tn.mjs';
import {backend, base, build, connect, fault, fixture, now, profile, reconcile, requireOK} from './lib/k8s.mjs';

const [probe, mode, count] = process.argv.slice(2);
const path = process.env.EVIDENCE || '.run/k8s/windows.jsonl';
const sha = execFileSync('git', ['rev-parse', '--short', 'HEAD'], {encoding:'utf8'}).trim();
const shake = probe === 'shake';
requireOK((shake || probe === 'bystander') && ['delete','kill','cut'].includes(mode) &&
  (mode !== 'cut' || shake) && Number.isSafeInteger(+count) && +count > 0, 'probe-arguments');

function upgrade() {
  return new Promise(resolve => {
    const headers = {Connection:'Upgrade', Upgrade:'websocket', 'Sec-WebSocket-Version':'13',
      'Sec-WebSocket-Key':randomBytes(16).toString('base64')};
    if (mode === 'cut') headers.Cookie = 'im_start=0';
    const req = http.request(base+'/v0/channels?apikey='+API_KEY, {headers,signal:AbortSignal.timeout(9500)});
    req.on('upgrade',(res,socket) => {
      resolve([res.statusCode, backend(res.headers['x-im-backend'])]);
      socket.destroy();
    });
    req.on('response',res => {resolve([res.statusCode,null]); res.resume();});
    req.on('error',() => resolve([0,null]));
    req.end();
  });
}

async function trial(round) {
  const r = {sha,build,profile,probe,mode,round,started:now(),interval:shake?50:125,events:[]};
  const jobs = [], accepted = new Map();
  let topic, client, timer;
  const publish = async () => {
    const id = cmid(), text = cmid();
    const resp = await client.req('pub', {topic,content:text,head:{[CMID]:id}},5000).catch(()=>null);
    if (resp?.code === 202 && resp.params?.seq) {
      accepted.set(id,{name:'carol',text,ack:now(),seq:resp.params.seq});
    }
    return [resp?.code || 0,resp?.params?.seq ?? null];
  };
  try {
    if (!shake) {
      ({topic} = await fixture()); // Created locally by tinode-2.
      client = await connect('carol',2);
      requireOK((await client.sub(topic)).code<300, 'subscribe');
    }
    timer = setInterval(() => {
      const t = now();
      jobs.push((shake?upgrade():publish()).then(([code,value])=>[t,code,now()-t,value]));
    },r.interval);
    await sleep(shake?2000:1500);
    r.faultOK = await fault(mode,0,r.events);
    await sleep(1000);
    clearInterval(timer);
    const zero = r.events[0].at;
    r.requests = (await Promise.all(jobs)).map(([t,...rest])=>[t-zero,...rest]);
    r.counts = {};
    r.refusedWindowsMs = [];
    let window;
    for (const [t,code] of r.requests) {
      r.counts[code] = (r.counts[code]??0)+1;
      if (code === (shake?101:202)) window = null;
      else {
        if (!window || code!==window[2]) r.refusedWindowsMs.push(window=[t,t,code]);
        window[1] = t;
      }
    }
    requireOK(r.faultOK && r.events.at(-1).event==='done','fault');
    if (!shake) {
      r.sql = reconcile(topic,accepted);
      requireOK(!client.closed && !r.counts[0] && r.counts[202]===r.sql.accepted &&
        r.sql.rows===r.sql.accepted && !r.sql.mismatch && !r.sql.missing && !r.sql.duplicates,'bystander-audit');
    }
    if (mode==='cut') {
      const isolated = r.events.find(x=>x.ready==='011')?.at;
      const restored = r.events.find(x=>x.event==='restore')?.at;
      const samples = r.requests.filter(([t])=>zero+t>=isolated+250 && zero+t<restored);
      requireOK(r.requests.some(([t,c,n,i])=>t<0 && c===101 && i===0) && samples.length>0 &&
        samples.every(([,c,n,i])=>c===101 && (i===1 || i===2)), 'cut-fallback');
    }
    if (mode==='kill') {
      r.reset = [];
      requireOK(await fault('delete',0,r.reset) && r.reset.at(-1).uidChanged,'reset');
    }
    r.ok = true;
  } finally {
    clearInterval(timer);
    client?.close();
    r.duration = now()-r.started;
    appendFileSync(path, JSON.stringify(r)+'\n');
    console.log(probe,mode,round,r.ok,r.counts,r.refusedWindowsMs);
  }
}
for (let round=1; round<=+count; round++) await trial(round);
