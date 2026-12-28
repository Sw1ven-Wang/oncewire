// Keep the same two real pages through every step. Browser assertions live
// here so the deployment controller never needs credentials or Node modules.
import {chromium} from 'playwright';
import {combined,quota} from './lib/k8s-optional.mjs';
import {spawn,execFileSync} from 'node:child_process';
import {createInterface} from 'node:readline';
import {appendFileSync} from 'node:fs';
import {CMID,cmid,sleep,until,group} from './lib/tn.mjs';
import {now,connect,browserUser,send,verifyDOM,requireOK,kube,sql,sha,reconcile,fault} from './lib/k8s.mjs';

const [scenario='up',round='1']=process.argv.slice(2);
const file=process.env.EVIDENCE || '.run/k8s/rolling.jsonl';
const rev=execFileSync('git',['rev-parse','--short','HEAD'],{encoding:'utf8'}).trim();
const browser=await chromium.launch();
const users=[];
const text=()=> 'Roll'+cmid().replaceAll('-','').slice(0,12);
const write=r=>{appendFileSync(file,JSON.stringify(r)+'\n');console.log(scenario,r.step,r.ok||r.error,r.ms,r.sql?.rows,r.maxGap);};
const invoke=(command,args,events)=>new Promise((resolve,reject)=>{
  const child=spawn(command,args,{stdio:['ignore','pipe','pipe']});
  createInterface({input:child.stdout}).on('line',l=>{
    try {events.push(JSON.parse(l));}catch{events.push({event:'unparsed'});}
  });
  // roll.Stop carries fixed diagnostics. Other exceptions can quote the
  // entire command (including a topic), so retain only type and source line.
  let reason,location;
  createInterface({input:child.stderr}).on('line',line=>{
    const frame=line.match(/File "(?:.*\/)?(roll-fault|roll|lab)\.py", line (\d+)/);
    const stop=line.match(/^roll\.Stop: ([a-z0-9 ]{1,100})$/);
    const exception=line.match(/^(?:\w+\.)*(\w+(?:Error|Exception|Expired)|Stop):/);
    if(frame)location=frame[1]+'.py:'+frame[2];
    if(exception)reason=stop?.[1]||exception[1];
  });
  child.on('error',e=>{reason=e.code;});
  child.on('close',(code,signal)=>{
    if(code===0)return resolve();
    reason??=events.findLast(e=>e.event==='stopped')?.reason||signal||'nonzero exit';
    events.push({event:'controller-failure',code,reason,location});
    console.error('controller failed',code,reason,location||'');
    reject(Error('controller'));
  });
});
const roll=(action,events)=>invoke('deploy/k8s/lab.sh',['roll',action,'--step'],events);
const inject=(action,events)=>invoke('python3',['-B','tests/roll-fault.py',action],events);
const ledger=new Map(), seqs=[], attempts=[], failed=[];
const query=(i,topic)=>JSON.parse(kube(['exec','tinode-'+i+'-0','--','wget','-qO-','http://127.0.0.1:6061/cluster?topic='+topic]));
const snapshot=(through)=>{
  const data=sql('SELECT id,SHA2(CONCAT_WS(CHAR(31),id,topic,seqid,`from`,createdat,IFNULL(head,""),IFNULL(content,""),IFNULL(deletedat,""),notifyroute),256) FROM messages '+
    (through?'WHERE id<='+through:'')+' ORDER BY id');
  const rows=data?data.split('\n'):[];
  return {rows:rows.length,id:+rows.at(-1)?.split('\t')[0]||0,sha256:sha(data)};
};
let f,writer,begin,second;
const groupFixture=async(owner,first='alice',other='bob')=>{
  const c=await connect('carol',owner),a=await connect(first,0),b=await connect(other,1);
  const title=text();
  try{return {topic:await group(c,[a,b],title),title};}finally{c.close();a.close();b.close();}
};

async function ensure(){
  if(!writer||writer.closed)writer=await connect('carol');
  const sub=await writer.req('sub',{topic:f.topic},1200);
  return sub.code<400;
}
async function pump(control){
  let retry=false;
  while(!control.stop){
    const id=cmid(), item={name:'carol',text:text(),at:now()};
    ledger.set(id,item);
    while(!item.ack){
      requireOK(now()-item.at<90000,'no-new-ack');
      if(retry||writer.closed){
        try {if(!await ensure()){await sleep(150);continue;}}catch{await sleep(150);continue;}
      }
      const t=now();
      const r=await writer.req('pub',{topic:f.topic,content:item.text,head:{[CMID]:id}},900).catch(()=>null);
      if(r?.code===202&&r.params?.seq){
        item.ack=now();item.seq=r.params.seq;
        seqs.push([t,item.ack,item.seq,writer.edge]);
        retry=false;
      }else{
        if(r?.code>=400)failed.push([t,r.code]);else attempts.push([t,now()]);
        retry=true;
        await sleep(120);
      }
    }
    await sleep(scenario==='mixed'?470:235);
  }
}

async function marks(pair=users,deadline=now()+90000){
  const messages=pair.map(()=>text());
  await Promise.all(pair.map((u,i)=>send(u,messages[i])));
  await until(()=>pair.every((u,i)=>u.ack.some(m=>m.text===messages[i])),deadline-now(),'page-ack');
  const posted=pair.map((u,i)=>u.ack.find(m=>m.text===messages[i]));
  await until(()=>pair.every((u,i)=>u.seen.has(posted[1-i].seq)),20000,'page-receive');
  return posted.map((m,i)=>[m.seq,m.ack,pair[1-i].seen.get(m.seq)]);
}

async function audit(row){
  const n=ledger.size;
  row.sql=reconcile(f.topic,ledger);
  row.dom=await Promise.all(users.map(u=>verifyDOM(u,ledger,n,30000)));
  const ids=new Set();
  let before=n+1;
  while(before>1){
    const msgs=await writer.history(f.topic,{before,limit:80});
    for(const m of msgs){
      requireOK(ledger.get(m.head?.[CMID])?.seq===m.seq,'history-id');
      ids.add(m.seq);
    }
    requireOK(ids.has(before-1),'history-gap');
    while(ids.has(before-1))before--;
  }
  row.historical=ids.size;
  row.snapshot=snapshot(begin.id);
  requireOK(JSON.stringify(begin)===JSON.stringify(row.snapshot),'old-rows-changed');
  const a=row.sql;
  requireOK(n===a.rows && a.accepted===n && !a.unknown&&!a.missing&&!a.duplicates&&!a.mismatch&&ids.size===n&&
    row.dom.every(v=>v.shown===n&&!v.missing&&!v.bad&&!v.duplicates),'reconcile');
  requireOK(JSON.stringify(reconcile(f.topic,ledger))===JSON.stringify(a),'late-write');
}

function measurements(r,starts){
  const delta=t=>t-r.started;
  const sends=seqs.filter(([t])=>t>=r.started);
  r.acks=sends.map(([t,a,s,i])=>[delta(t),delta(a),s,i]);
  r.maxGap=Math.max(0,...sends.slice(1).map((x,i)=>x[1]-sends[i][1]));
  r.refused=failed.filter(([t])=>t>=r.started).map(([t,k])=>[delta(t),k]);
  r.unanswered=attempts.filter(([t])=>t>=r.started).map(([t,end])=>[delta(t),delta(end)]);
  const windows=[];
  for(const [t] of [...r.refused,...r.unanswered].sort((a,b)=>a[0]-b[0])){
    if(windows.length&&windows.at(-1)[1]>=t)continue;
    const end=r.acks.find(([q])=>q>t)?.[1]??null;
    windows.push([t,end]);
  }
  r.refusedWindows=windows;
  r.unwritableMs=windows.reduce((d,[a,b])=>d+(b==null?0:b-a),0);
  r.web=users.map((u,i)=>({closes:u.closes.filter(([t])=>t>=r.started).map(([t,n])=>[delta(t),n]),
    routes:u.routes,refused:u.rejected.slice(starts[i]),hi:u.hi,
    acks:u.ack.filter(x=>x.ack>=r.started).map(x=>[delta(x.ack),x.seq])}));
  r.rejected=r.refused.length+r.web.reduce((n,u)=>n+u.refused.length,0);
  r.ms=now()-r.started;
}

async function ownerCheck(row,topic){
  const views=[0,1,2].map(i=>query(i,topic));
  const owners=views.map(v=>v.Owner);
  requireOK(new Set(owners).size===1&&new Set(views.map(v=>v.Ring)).size===1&&views.every(v=>v.Writable),'owners');
  row.owners.push(owners);
  row.nodes=views;
}

async function secondTraffic(ctrl,items,events){
  let client;
  try{
    while(!ctrl.stop){
      const id=cmid(), item={name:'carol',text:text(),at:now()};
      items.set(id,item);
      while(!item.ack){
        requireOK(now()-item.at<90000,'second-session');
        try{
          if(!client||client.closed)client=await connect('carol');
          const sub=await client.req('sub',{topic:second.topic},1000);
          if(sub.code>=400){await sleep(120);continue;}
          const r=await client.req('pub',{topic:second.topic,head:{[CMID]:id},content:item.text},900);
          if(r.code===202){
            item.ack=now();item.seq=r.params.seq;
          }else events.push({at:now(),event:'second-refusal',code:r.code});
        }catch{events.push({event:'second-timeout',at:now()});}
        if(!item.ack)await sleep(120);
      }
      await sleep(900);
    }
  }finally{client?.close();}
}

async function hold(r){
  const items=new Map(),ctrl={};
  const pair=await Promise.all(['dave','eve'].map((name,i)=>browserUser(browser,name,i*2,second,items)));
  const pages=()=>pair.map(u=>({routes:u.routes,refused:u.rejected,closes:u.closes.length,
    hi:u.hi,acks:u.ack.length,seen:u.seen.size,inflight:u.inflight.size}));
  const probe=async()=>{
    // Include resubscription in the same 90 s deadline. All four pages
    // must receive a fresh publish before sending another marker.
    const at=now();
    const up=u=>[...u.seen.values()].some(t=>t>=at);
    await until(()=>[...users,...pair].every(up),90000,'four-pages-receiving');
    await Promise.all([marks(users,at+90000),marks(pair,at+90000)]);
    r.events.push({event:'four-pages',at:now(),elapsed:now()-at,pages:pages()});
  };
  await Promise.all([marks(),marks(pair)]);
  const start=now();
  await ownerCheck(r,second.topic);
  await ownerCheck(r,f.topic);
  requireOK(r.owners[0][0]==='tinode-0'&&r.owners[1][0]==='tinode-2','mixed-owners');
  let error;
  const secondPump=secondTraffic(ctrl,items,r.events).catch(e=>{error=e;});
  try{
    for(const [i,operation] of [[0,'delete'],[2,'delete'],[0,'kill'],[2,'kill']]){
      await sleep(27000);
      const record=[];
      r.faults.push(record);
      requireOK(await fault(operation,i,record),'mixed-fault');
      await sleep(2200);
      await ownerCheck(r,second.topic);await ownerCheck(r,f.topic);
      await probe();
      if(error)throw error;
    }
    while(now()-start<301000){
      await sleep(Math.min(18000,301000-(now()-start)));
      await probe();
      if(error)throw error;
    }
  }finally{
    ctrl.stop=true;
    await secondPump;
    r.held=now()-start;
    r.second=reconcile(second.topic,items);
    r.second.pages=pages();
    r.second.acks=[...items.values()].map(({at,ack,seq})=>[at-r.started,ack?ack-r.started:null,seq]);
  }
  if(error)throw error;
  r.second.dom=await Promise.all(pair.map(u=>verifyDOM(u,items,items.size,30000)));
  requireOK(r.second.dom.every(v=>v.shown===items.size&&!v.missing&&!v.bad&&!v.duplicates),'second-pages');
  await Promise.all(pair.map(u=>u.ctx.close()));
  requireOK(r.second.accepted===items.size && !r.second.mismatch && !r.second.missing &&
    !r.second.duplicates && !r.second.unknown && r.held>=300000,'second-rows');
}

async function stage(step,action){
  const r={rev,scenario,round,step,started:now(),events:[],owners:[],faults:[],baseline:begin};
  const starts=users.map(u=>u.rejected.length),ctrl={};
  let error;
  const pumping=pump(ctrl).catch(e=>{error=e;});
  try{
    await until(()=>seqs.some(([t])=>t>=r.started),15000,'first-ack');
    await action(r);
    if(scenario==='combined'){await combined(r.optional={});await quota(r.optional);}
    if(error)throw error;
    const resumed=now();
    r.marks=await marks();
    await until(()=>seqs.some(([t])=>t>=resumed),90000,'writer');
    ctrl.stop=true;
    await pumping;
    if(error)throw error;
    await audit(r);
    if(step!=='incompatible'&&step!=='unready')await ownerCheck(r,f.topic);
    r.ok=true;
    r.unrecovered=0;
  }catch(e){
    r.unrecovered=1;
    r.error=/^[a-zA-Z0-9-]+$/.test(e.message)||/^timeout waiting for [a-z-]+$/.test(e.message)?e.message:e.name;
    r.line=e.stack?.match(/(?:k8s-roll|k8s)\.mjs:\d+/)?.[0];
    throw e;
  }finally{
    ctrl.stop=true;
    await pumping;
    measurements(r,starts);
    if(!r.sql){try{r.sql=reconcile(f.topic,ledger);}catch{r.noSQL=true;}}
    write(r);
  }
}
function matrix(name,a,b){
  execFileSync('node',['tests/roll-matrix.mjs','kind',name,String(a),String(b)],{
    env:{...process.env,EVIDENCE:'.run/k8s/matrix.jsonl'},stdio:'pipe'});
}
const member=action=>stage(action, r=>roll(action,r.events));
try{
  begin=snapshot();
  f=await groupFixture(scenario==='down'?0:2);
  if(scenario==='mixed')second=await groupFixture(0,'dave','eve');
  users.push(...await Promise.all(['alice','bob'].map((name,i)=>browserUser(browser,name,i,f,ledger))));
  requireOK(await ensure(),'join');
  await marks();
  switch(scenario){
  case 'partial':
    await stage(scenario,r=>invoke('python3',['-B','tests/roll-fault.py','partial',f.topic],r.events));break;
  case 'legacy':case 'window':
    await stage(scenario,r=>inject(scenario,r.events));break;
  case 'incompatible':
    await stage(scenario,async r=>{await inject(scenario,r.events);await inject('excluded',r.events);});
    await member('rollback');break;
  case 'unready':
    await member('up');
    await stage(scenario,async r=>{await inject(scenario,r.events);await inject('unready-repair',r.events);});
    await member('rollback');await member('rollback');break;
  case 'up':case 'down':case 'mixed':case 'raise':case 'lower':case 'combined':
    await member(['mixed','combined'].includes(scenario)?'up':scenario);
    if(scenario==='mixed')await stage('hold',hold);
    if(scenario==='up'&&round==='1')matrix('next-bridge',0,1);
    await member('resume');
    if(scenario==='up'&&round==='1')matrix('bridge-next',2,1);
    await member('resume');
    if(scenario==='up'&&round==='1')matrix('next-next',0,1);
    break;
  default: throw Error('unknown-scenario');
  }
}catch(e){
  console.error('trial failed',e.name,e.stack?.match(/(?:k8s-roll|k8s)\.mjs:\d+/)?.[0]);
  process.exitCode=1;
}finally{
  writer?.close();
  await browser.close();
}
