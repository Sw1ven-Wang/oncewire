import {execFile, spawn} from 'node:child_process';
import {createInterface} from 'node:readline';
import {base, build, browserUser, connect, now, requireOK as check, sha, sql} from './k8s.mjs';
import {signup, until} from './tn.mjs';

export const edges = [0,1,2];
const pod = i => 'tinode-'+i+'-0';

// kubectl still goes through lab.verify. Do not block traffic on a sampler or
// print child arguments, protocol frames, database keys or exception details.
function read(command,args,input) {
  return new Promise((resolve,reject)=>{
    const child=execFile(command,args,{timeout:12000,maxBuffer:8<<20},(err,out)=>{
      if (err) reject(Error(command===process.env.KAFKA_PROBE?'kafka-read':'lab-read'));
      else resolve(out.trim());
    });
    child.stdin.on('error',()=>{});
    child.stdin.end(input);
  });
}
const kube = (args,input) => read('deploy/k8s/lab.sh',['kubectl',...args],input);
const wget = async (name,path) => kube(['exec',name,'--','wget','-T','3','-qO-','http://127.0.0.1:'+path]);
export const kafka = async start => JSON.parse(await read(process.env.KAFKA_PROBE,start?[JSON.stringify(start)]:[]));
export const records = async () => JSON.parse(await wget('receiver','6062/records')) || [];

export async function health() {
  const all = JSON.parse(await kube(['get','pods','-o','json'])).items;
  const identities = {};
  for (const name of [...edges.map(pod),'db-0','notify','receiver','redis','kafka']) {
    const p=all.find(x=>x.metadata.name===name), s=p?.status.containerStatuses?.[0];
    check(s?.ready && !p.metadata.deletionTimestamp,'pod-health');
    identities[name]=s.containerID;
  }
  const views=await Promise.all(edges.map(async i=>JSON.parse(await wget(pod(i),'6061/cluster'))));
  check(new Set(views.map(v=>v.Ring)).size===1 && views.every((v,i)=>
    v.Node==='tinode-'+i && v.Members===3 && v.Writable && v.Release.Build===build && v.Release.Protocol===2 &&
    Object.values(v.Peers).length===2 && Object.values(v.Peers).every(x=>x.Stable&&x.Wire===2&&x.Schema===120)),'cluster-health');
  check(sql("SELECT value FROM kvmeta WHERE `key`='version'")==='120','schema');
  return identities;
}

export async function metrics(i) {
  const body=(await wget(pod(i),'6061/metrics')).split('\n');
  const value=k=>Number(body.find(s=>s.startsWith('tinode_'+k+' '))?.split(' ')[1]);
  check(value('rate_redis')===1 && value('notify_enabled')===1 && value('rate_per_second')===10 &&
    value('rate_burst')===30,'optional-mode');
  return {at:now(),admit:value('rate_admitted_total'),rate:value('throttled_total{kind="rate"}'),
    calls:value('rate_redis_seconds_count'),enqueued:value('publish_enqueued_total')};
}

export async function redis() {
  const text=await kube(['exec','redis','--','sh','-ec','redis-cli --raw TIME; redis-cli INFO commandstats']);
  const [s,us]=text.split('\n');
  const calls=cmd=>Number(text.match(new RegExp('cmdstat_'+cmd+':calls=([0-9]+)'))?.[1]||0);
  return {us:+s*1e6 + +us,gets:calls('get'),sets:calls('set')};
}

// The lab is exclusive. Scope by high-water mark, not by the expected cmids.
// Old, finished notification rows can expire while the run is in progress.
export async function backlog(after) {
  const text=await kube(['exec','-i','db-0','--','sh','-ec','MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -N -B tinode'],
    `SELECT ROUND(UNIX_TIMESTAMP(NOW(3))*1000),COUNT(*),
    COUNT(o.publishedat),COUNT(o.plannedat),
    COUNT(IF(o.publishedat IS NULL OR o.plannedat IS NULL OR EXISTS
     (SELECT 1 FROM notify_tasks q WHERE q.msgid=o.msgid AND q.state IN ('ready','sending','retry')),1,NULL))
    FROM notify_outbox o WHERE o.canceled=0 AND o.msgid>${after}`);
  const [at,total,published,planned,open]=text.split('\t').map(Number);
  check(Number.isFinite(open),'bad-backlog');
  return {at,total,published,planned,open};
}

export async function pause(events) {
  const child=spawn('python3',['-B','tests/joint-drill.py','--pause'],{stdio:['pipe','pipe','inherit']});
  child.stdin.on('error',()=>{});
  const closed=new Promise(resolve=>child.on('close',resolve));
  createInterface({input:child.stdout}).on('line',s=>events.push(JSON.parse(s)));
  try {
    await until(()=>events.length || child.exitCode!=null,8000,'consumer-stop');
    check(events[0]?.event==='paused','consumer-stop');
  } catch(e) { child.stdin.end(); await closed; throw e; }
  return async ()=>{
    child.stdin.end('resume\n');
    check(await closed===0 && events[1]?.sameUnreadyWorker,'consumer-resume');
  };
}

export async function fixture(browser,clients,trace,ledger) {
  const users={};
  for (const name of ['Alice','Bob','Carol']) {
    const c=await signup(base);
    clients.push(c);
    const [login,password]=c.secret.split(':');
    check(/^qa[a-f0-9]+$/.test(login),'account');
    const id=sql("SELECT userid FROM auth WHERE scheme='basic' AND uname='basic:"+login+"'");
    check(/^-?\d+$/.test(id),'user-id');
    users[name]={id,c,login,password,uid:c.uid};
  }
  const {Alice,Bob,Carol}=users;
  for (const u of [Bob,Carol]) {
    check((await Alice.c.sub(u.uid)).code<300 && (await u.c.sub(Alice.uid)).code<300,'pair');
    u.topic=sql(`SELECT s.topic FROM subscriptions s JOIN subscriptions a USING(topic)
      WHERE s.userid=${u.id} AND a.userid=${Alice.id} AND LEFT(s.topic,3)='p2p'`);
    check(/^p2p[\w-]+$/.test(u.topic),'private-topic');
    sql(`INSERT INTO devices(userid,hash,deviceid,platform,lastseen,lang)
      VALUES(${u.id},LEFT(REPLACE(UUID(),'-',''),16),UUID(),'web',UTC_TIMESTAMP(),'zh')`);
    check((await u.c.leave(Alice.uid)).code<300,'leave');
  }
  for (const u of Object.values(users)) u.c.close();
  await until(()=>Object.values(users).every(u=>u.c.closed),5000,'setup-closed');
  const view=JSON.parse(await wget(pod(0),'6061/cluster?topic='+Bob.topic));
  const target=edges.find(i=>'tinode-'+i===view.Owner);
  check(target!=null,'owner');
  const page=await browserUser(browser,Bob.login,target,{title:Alice.login,topic:Alice.uid,trace},ledger,Bob.password);
  const login=async i=>{
    const c=await connect('writer'+i,i,false);
    clients.push(c);
    await c.login(Alice.login,Alice.password);
    check(c.uid===Alice.uid,'account-mismatch');
    for(const u of [Bob,Carol]) check((await c.sub(u.uid)).code<300,'alice-attach');
    return c;
  };
  return {target,page,login,users,connections:await Promise.all(edges.map(login))};
}

export function totals(after) {
  const [last,messages,keys,outbox,tasks]=sql(`SELECT COALESCE(MAX(id),0),COUNT(*),
    (SELECT COUNT(*) FROM msgdedup),(SELECT COUNT(*) FROM notify_outbox WHERE msgid>${after}),
    (SELECT COUNT(*) FROM notify_tasks WHERE msgid>${after}) FROM messages`).split('\t').map(Number);
  return {last,messages,keys,outbox,tasks};
}

export function database(after,users,ledger) {
  const {Alice,Bob,Carol}=users;
  const ms=column=>'ROUND(UNIX_TIMESTAMP('+column+')*1000)';
  const raw=sql(`SELECT d.cmid,m.id,m.seqid,${ms('m.createdat')},SHA2(JSON_UNQUOTE(m.content),256),
    m.notifyroute=1 AND m.deletedat IS NULL AND m.\`from\`=${Alice.id} AND o.sender=d.userid
    AND d.cmid=JSON_UNQUOTE(JSON_EXTRACT(m.head,'$."x-im-cmid"')) AND o.canceled=0 AND o.reason=''
    AND o.topic=m.topic AND o.seqid=m.seqid AND t.userid=o.recipient
    AND o.instance=CONCAT(x.id,'-',TIMESTAMPDIFF(MICROSECOND,'1970-01-01',x.createdat) DIV 1000),
    CASE WHEN o.recipient=${Bob.id} AND m.topic='${Bob.topic}' THEN 'Bob'
         WHEN o.recipient=${Carol.id} AND m.topic='${Carol.topic}' THEN 'Carol' ELSE 'unexpected' END,
    o.msgid,o.instance,o.shard,o.online,${ms('o.createdat')},${ms('o.publishedat')},${ms('o.plannedat')},
    t.state,t.reason,t.attempts,${ms('t.finishedat')}
    FROM messages m LEFT JOIN msgdedup d ON d.topic=m.topic AND d.seqid=m.seqid AND d.userid=m.\`from\`
    LEFT JOIN topics x ON x.name=m.topic LEFT JOIN notify_outbox o ON o.msgid=m.id
    LEFT JOIN notify_tasks t ON t.msgid=m.id WHERE m.id>${after} ORDER BY m.id`);
  return raw.split('\n').filter(Boolean).map(line=>{
    const [id,row,seq,written,digest,valid,to,msgid,instance,shard,online,created,published,planned,
      state,reason,attempts,finished]=line.split('\t');
    const item=ledger.get(id);
    check(item && item.to===to && valid==='1' && digest===sha(item.text),'unexpected-database-row');
    return {id,row:+row,seq:+seq,written:+written,outbox:+msgid,instance,shard:+shard,online:+online,
      created:+created,published:+published,planned:+planned,task:{state,reason,attempts:+attempts,finished:+finished}};
  });
}
