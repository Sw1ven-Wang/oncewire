// Default Compose shutdown: hold an upload on the owner and publish through a peer.
// Use only a dedicated three-node Compose test project with the drain switch off.
import {execFileSync} from 'node:child_process';
import {once} from 'node:events';
import http from 'node:http';
import {API_KEY, CMID, cmid, group, sleep, sql, until, user} from './lib/tn.mjs';

const {PROJECT,IMAGE,PORT0,PORT2} = process.env;
if (!/^im-dev-[a-z0-9-]+$/.test(PROJECT) || !/^im-dev:[a-z0-9.-]+$/.test(IMAGE) ||
    ![PORT0,PORT2].every(p => /^65\d\d$/.test(p))) throw Error('isolated test project required');
const docker = (...cmd) => execFileSync('docker',cmd,{encoding:'utf8',stdio:'pipe',timeout:12000}).trim();
const target = PROJECT+'-tinode-2-1';
const id = docker('inspect','-f','{{.Id}}',target);
if (docker('inspect','-f','{{.Config.Image}}',id)!==IMAGE) throw Error('unexpected image');
const host = 'http://127.0.0.1:'+PORT2;
const r = {started:Date.now(),build:(await (await fetch(host+'/build-id.txt')).text()).trim(),writes:[]};
const sender = await user('alice','http://127.0.0.1:'+PORT0);
const owner = await user('carol',host);
let upload, signaled;
try {
  const topic = await group(owner,[sender]);
  // A 100 Continue proves the target handler is already reading the request body.
  upload = http.request(host+'/v0/file/u/',{method:'POST',headers:{
    'X-Tinode-APIKey':API_KEY, 'X-Tinode-Auth':'Token '+owner.token,
    Expect:'100-continue', 'Content-Type':'multipart/form-data; boundary=upload'
  },signal:AbortSignal.timeout(8000)});
  const reply = once(upload,'response').then(([res])=>{res.resume();return res.statusCode;},()=>0);
  const ready = once(upload,'continue');
  upload.flushHeaders();
  await ready;
  upload.write('--upload\r\nContent-Disposition: form-data; name="file"; filename="probe.bin"\r\n\r\n');
  const zero = Date.now();
  docker('kill','--signal=TERM',id);
  signaled = true;
  await until(async () => {
    try { await (await fetch(host+'/build-id.txt',{signal:AbortSignal.timeout(300)})).arrayBuffer(); }
    catch { return true; }
  },1000,'listener-stop');
  r.stoppedAccepting = Date.now()-zero;
  const ids = [];
  for (let i=0; i<3; i++) {
    const key=cmid(), at=Date.now()-zero;
    ids.push(key);
    const ctrl=await sender.pub(topic,cmid(),{[CMID]:key},400).catch(()=>null);
    r.writes.push([at,ctrl?.code??0,Date.now()-zero]);
    await sleep(80);
  }
  r.release = Date.now()-zero;
  upload.end(Buffer.concat([Buffer.alloc(1024),Buffer.from('\r\n--upload--\r\n')]));
  r.upload = await reply;
  r.exit = Number(docker('wait',id));
  r.stopped = Date.now()-zero;
  const keys = ids.map(k=>"'"+k+"'").join(',');
  r.rows = sql('SELECT COUNT(*),COUNT(DISTINCT d.cmid) FROM messages m JOIN msgdedup d '+
    'ON m.topic=d.topic AND m.seqid=d.seqid WHERE d.cmid IN ('+keys+')',PROJECT).trim().split('\t').map(Number);
  r.ok = r.upload===200 && r.exit===0 && r.release<2000 && r.writes.every(([,code])=>code===202)
    && r.rows[0]===3 && r.rows[1]===3;
  if (!r.ok) process.exitCode=1;
} finally {
  upload?.destroy();
  sender.close();
  owner.close();
  if (signaled) docker('start',id);
  r.duration=Date.now()-r.started;
  console.log(JSON.stringify(r));
}
