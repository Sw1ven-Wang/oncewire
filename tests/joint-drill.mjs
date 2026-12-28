// Start with python3 -B tests/joint-drill.py so the cluster, broker tunnel,
// memory monitor and worker cleanup all belong to the same checkout.
import {chromium} from 'playwright';
import {execFileSync} from 'node:child_process';
import {writeFileSync} from 'node:fs';
import {CMID,cmid,sleep,until} from './lib/tn.mjs';
import {now,profile,build,requireOK as check,fault,verifyDOM,paints} from './lib/k8s.mjs';
import {edges,metrics,backlog,health,records,kafka,pause,redis,fixture,totals,database} from './lib/joint-k8s.mjs';

const scenario=process.argv[2];
const replacing=['replace','joint'].includes(scenario);
const pausing=['pause','joint'].includes(scenario);
const bursting=['quota','joint'].includes(scenario);
const run={scenario,build,started:now(),command:'python3 -B tests/joint-drill.py '+scenario,
  rev:execFileSync('git',['rev-parse','--short','HEAD'],{encoding:'utf8'}).trim(),
  worker:[],fault:[],samples:[],rejoins:[],normalMs:180,retryMs:330};
const clients=[], ledger=new Map(), trace={frames:[],subscriptions:[],history:[]};
const queue=[], pending=new Set();
let f,browser,active=edges,serial=0,retired,resume,error,stop=false,traffic,sampling;
const deadline=run.started+115000;
const wait=(test,name,ms=25000)=>until(async()=>{
  if(error)throw error;
  return test();
},Math.min(ms,deadline-now()),name);
const stable=s=>s.members===1 && s.state==='Stable' && s.end.every((v,i)=>v===s.committed[i]);
const sample=async()=>{
  const s=await backlog(run.before.last);
  run.samples.push(s);
  return s;
};

async function attempt(item,edge,replay) {
  const c=f.connections[edge];
  if(c.reattach?.has(item.to)) {
    const sub=await c.req('sub',{topic:f.users[item.to].uid},1200).catch(()=>null);
    run.rejoins.push({at:now(),id:item.id,edge,to:item.to,code:sub?.code||0});
    if(!sub || sub.code>=400) {
      queue.push({item,replay});
      return;
    }
    c.reattach.delete(item.to);
  }
  const a={at:now(),edge};
  if(replay)a.replay=true;
  item.attempts.push(a);
  const r=await c.req('pub',{topic:f.users[item.to].uid,head:{[CMID]:item.id},content:item.text},1400).catch(()=>null);
  a.end=now();
  a.code=r?.code||0;
  if(a.code===202) {
    a.seq=r.params?.seq;
    a.dup=!!r.params?.dup;
    check(a.seq>0 && (!item.ack || (a.dup&&a.seq===item.seq)),'ack-sequence');
    if(!item.ack) {item.ack=a.end;item.seq=a.seq;}
    return;
  }
  if(a.code===429)check(r.params?.what==='rate','non-rate-refusal');
  if(a.code===503 && r.params?.what==='rate_unavailable')a.quotaUnavailable=true;
  if([409,502,503,0].includes(a.code)) (c.reattach??=new Set()).add(item.to);
  queue.push({item,replay});
}

function schedule(item,edge,replay=false) {
  const p=attempt(item,edge,replay).catch(e=>{error=e;}).finally(()=>pending.delete(p));
  pending.add(p);
  p.edge=edge;
}

function issue(burst=false) {
  const i=serial++;
  const item={id:cmid(),text:cmid(),queued:now(),to:i%2?'Bob':'Carol',attempts:[],burst};
  ledger.set(item.id,item);
  const slot=active.length===3? i%3 : (Math.floor(i/2)+i)%2;
  schedule(item,active[slot]);
  return item;
}

async function pump() {
  let next=now(), retry=0,index=0;
  while(!stop && !error) {
    check(now()<deadline,'traffic-deadline');
    if(now()>=next) { issue(); next=now()+run.normalMs; }
    if(queue.length && now()>=retry) {
      const {item,replay}=queue.shift();
      schedule(item,active[index++%active.length],replay);
      retry=now()+run.retryMs;
    }
    await sleep(10);
  }
}

async function replace() {
  const i=f.target;
  // A final scrape while still attached avoids losing admission counters at
  // process exit. The other two sockets keep publishing during this handoff.
  active=edges.filter(e=>e!==i);
  await Promise.all([...pending].filter(p=>p.edge===i));
  run.retiring=await metrics(i);
  retired=f.connections[i];
  check(!retired.closed,'target-not-connected');
  check(await fault('delete',i,run.fault),'replacement');
  check(retired.closed,'target-not-disconnected');
  run.senderClosed=retired.closedAt;
  f.connections[i]=await f.login(i);
  active=edges;
  run.senderRejoined=now();
  await wait(()=>[...ledger.values()].some(m=>m.to==='Bob'&&m.attempts[0]?.at>=run.senderRejoined&&m.ack),'new-ack');
  const through=Math.max(...[...ledger.values()].filter(m=>m.to==='Bob'&&m.ack).map(m=>m.seq));
  await wait(async()=>{
    await paints(f.page);
    for(let seq=1;seq<=through;seq++) if(!f.page.seen.has(seq)||!f.page.paints.has(seq))return false;
    return true;
  },'browser-recovery',35000);
  run.caughtUp={at:now(),through};
}

async function send() {
  if(pausing)resume=await pause(run.worker);
  run.redisStart=await redis();
  const first=issue();
  for(let i=1;i<6;i++){await sleep(run.normalMs);issue();}
  await wait(()=>first.ack,'warmup');
  schedule(first,1,true); // A deliberate, charged duplicate on another socket.
  await sleep(run.normalMs);
  traffic=pump().catch(e=>{error=e;});
  if(bursting) {
    run.burstStart=now();
    for(let j=0;j<15;j++) {
      for(let i=0;i<3;i++)issue(true);
      await sleep(40);
    }
    run.burstEnd=now();
  }
  if(replacing) {
    await sleep(Math.max(0,run.redisStart.us/1000+3100-now()));
    await replace();
  }
  if(pausing) {
    await sleep(Math.max(0,run.worker[0].at+12000-now()));
    run.heldKafka=await kafka();
    run.held=await sample();
    await resume();
    resume=null;
  }
  await sleep(2100);
  await wait(()=>!queue.length && !pending.size && [...ledger.values()].every(m=>m.ack),'retry-drain');
  stop=true;
  await traffic;
  await Promise.all(pending);
  run.redisEnd=await redis();
}

function reconcile(rows,events,requests) {
  const messages=new Map(rows.map(r=>[r.id,r]));
  const byRow=new Map(rows.map(r=>[r.row,r]));
  const byEvent=new Map(rows.map(r=>[r.instance+'/'+r.seq,r]));
  check(rows.length===ledger.size && messages.size===rows.length && byEvent.size===rows.length,'row-count');
  for (const row of rows) Object.assign(row,{kafka:[],deliveries:[],accepted:[]});
  for (const event of events) {
    const r=byRow.get(event.ID);
    check(r && r.instance===event.Instance && r.seq===event.Seq,'unexpected-kafka-record');
    r.kafka.push({at:event.At,partition:event.Partition,offset:event.Offset});
  }
  // /records is the raw HTTP log. Keep every request, and keep the first
  // successful receipt per event in a separate idempotent test inbox.
  const inbox=new Set();
  for(const req of requests) {
    const r=byEvent.get(req.event);
    check(r && !req.legacy && !req.self,'unexpected-delivery');
    check(['accepted','transient'].includes(req.result),'receiver-mode');
    r.deliveries.push({at:req.at,silent:req.silent,result:req.result});
    if(req.result==='accepted' && !inbox.has(req.event)) {
      inbox.add(req.event);
      r.accepted.push(req.at);
    }
  }
  run.inbox=inbox.size;
  for(const [at,seq,id] of trace.frames) {
    const r=messages.get(id);
    check(r && r.seq===seq,'unexpected-frame');
    (r.frames??=[]).push(at);
  }
  let order=0;
  for(const [seq,visible] of f.page.paints) {
    const r=messages.get(visible.id);
    check(r && r.seq===seq,'unexpected-bubble');
    r.paint={at:visible.at,order:++order};
  }
  return messages;
}

function save(messages=new Map()) {
  const rows=[...ledger.values()].map(({text,...item})=>{
    const a=item.attempts[0];
    const {instance,...evidence}=messages.get(item.id)||{};
    return {...item,at:a?.at,edge:a?.edge,...evidence};
  });
  run.issued=ledger.size;
  run.finished=now();
  writeFileSync(process.env.EVIDENCE,[run,...rows].map(x=>JSON.stringify(x)+'\n').join(''),{flag:'wx'});
}

async function main() {
  check(profile==='all','wrong-profile');
  const initial=await health();
  browser=await chromium.launch();
  f=await fixture(browser,clients,trace,ledger);
  run.target=f.target;
  run.before=totals(0);
  run.cleanStart=await backlog(0);
  check(!run.cleanStart.open,'initial-backlog');
  run.kafkaStart=await kafka();
  check(stable(run.kafkaStart),'initial-lag');
  const prior=await records();
  run.metricsStart=await Promise.all(edges.map(metrics));
  sampling=(async()=>{
    while(!run.endSampling && !error) {await sample();await sleep(450);}
  })().catch(e=>{error=e;});
  await send();
  run.metricsEnd=await Promise.all(edges.map(metrics));
  await wait(async()=>{
    const s=run.samples.at(-1);
    return s && s.total===ledger.size && !s.open;
  },'notification-drain',35000);
  await wait(async()=>stable(await kafka()),'offset-drain');
  run.endSampling=true;
  await sampling;
  delete run.endSampling;
  const n=[...ledger.values()].filter(m=>m.to==='Bob').length;
  run.dom=await verifyDOM(f.page,ledger,n,15000);
  run.dom.outOfOrder=await f.page.page.evaluate(()=>window.lab.outOfOrder);
  run.browser={routes:f.page.routes,closes:f.page.closes.map(x=>x[0]),subscriptions:trace.subscriptions,
    frames:trace.frames.length,sequence:trace.frames.map(x=>x[1]),history:trace.history,terms:f.page.terms};
  const final=await health();
  run.changed=Object.keys(initial).filter(k=>initial[k]!==final[k]);
  const {records:events,...status}=await kafka(run.kafkaStart.end);
  run.kafkaEnd=status;
  const raw=await records();
  check(JSON.stringify(raw.slice(0,prior.length))===JSON.stringify(prior),'receiver-reset');
  const requests=raw.slice(prior.length);
  run.receiverRequests=requests.length;
  run.after=totals(run.before.last);
  const rows=database(run.before.last,f.users,ledger);
  run.cleanEnd=await backlog(0);
  check(JSON.stringify(totals(run.before.last))===JSON.stringify(run.after),'late-rows');
  const late=await kafka();
  check(stable(late) && late.end.every((v,i)=>v===status.end[i]) &&
    (await records()).length===raw.length,'late-notification');
  save(reconcile(rows,events,requests));
}

try {
  await main();
} catch(e) {
  run.error=/^[a-z-]+$|^timeout waiting for [a-z-]+$/.test(e.message)?e.message:e.name;
  run.line=e.stack?.match(/(?:joint-drill|joint-k8s|k8s|tn)\.mjs:\d+/)?.[0];
  console.error('joint drill failed',run.error,run.line);
  process.exitCode=1;
} finally {
  stop=true;run.endSampling=true;
  if(resume)await resume().catch(()=>{run.resumeFailed=true;});
  await Promise.allSettled([traffic,sampling,...pending]);
  if(run.error)save();
  clients.forEach(c=>c.close());
  await browser?.close();
}
