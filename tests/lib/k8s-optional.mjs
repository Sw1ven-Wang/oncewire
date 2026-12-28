import {signup, CMID, cmid, until, group, sleep} from './tn.mjs';
import {base, sql, kube, requireOK, connect, now} from './k8s.mjs';

// Notification routing applies to private topics. A group-only run would
// succeed even if the worker never reached Kafka.
export async function combined(result) {
  const a = await signup(base), b = await signup(base);
  try {
    requireOK((await a.sub(b.uid)).code < 300 && (await b.sub(a.uid)).code < 300, 'pair-sub');
    const username = b.secret.split(':')[0];
    requireOK(/^qa[a-f0-9]+$/.test(username),'account');
    const id = sql("SELECT userid FROM auth WHERE scheme='basic' AND uname='basic:"+username+"'");
    requireOK(/^-?[0-9]+$/.test(id),'account-number');
    sql("INSERT INTO devices(userid,hash,deviceid,platform,lastseen,lang) VALUES("+
      id+",LEFT(REPLACE(UUID(),'-',''),16),UUID(),'web',UTC_TIMESTAMP(),'zh')");
    requireOK((await b.leave(a.uid)).code < 300,'pair-leave');
    const key = cmid();
    const content=cmid();
    const r = await a.pub(b.uid,content,{[CMID]:key});
    const repeat=await a.pub(b.uid,content,{[CMID]:key});
    requireOK(repeat.params?.dup&&repeat.params.seq===r.params?.seq,'pair-retry');
    requireOK(r.code === 202 && r.params?.seq,'pair-publish');
    await until(() => {
      const row = sql("SELECT COUNT(*),SUM(o.publishedat IS NOT NULL),SUM(o.plannedat IS NOT NULL),"+
        "MAX(CONCAT(o.instance,'/',o.seqid)),SUM(t.state='accepted')"+
        " FROM notify_outbox o JOIN messages m ON m.id=o.msgid JOIN msgdedup d ON d.topic=o.topic"+
        " AND d.seqid=m.seqid LEFT JOIN notify_tasks t ON t.msgid=m.id WHERE m.notifyroute=1 AND o.recipient="+id+" AND d.cmid='"+key+"'");
      const columns=row.split('\t');
      result.outbox=columns.slice(0,3).map(Number);
      result.acceptedTasks=+columns[4];
      const seen = JSON.parse(kube(['exec','receiver','--','wget','-qO-','http://127.0.0.1:6062/records'])) || [];
      result.deliveries = seen.filter(v => !v.legacy && v.event===columns[3] && v.result==='accepted').length;
      return result.outbox.join()==='1,1,1'&&result.deliveries===1&&result.acceptedTasks===1;
    },30000,'notified');
    result.redis = [0,1,2].map(i => {
      const text = kube(['exec','tinode-'+i+'-0','--','wget','-qO-','http://127.0.0.1:6061/metrics']);
      requireOK(/^tinode_rate_redis 1$/m.test(text),'redis');
      return +text.match(/^tinode_rate_redis_seconds_count (\d+)$/m)?.[1];
    });
    requireOK(result.redis.some(v=>v>0),'no-checks');
  } finally {a.close();b.close();}
}

export async function quota(result) {
  const owner=await signup(base), peers=[];
  try {
    const topic=await group(owner,[]);
    requireOK(/^grp[\w-]+$/.test(topic),'quota-topic');
    for(const i of [0,1,2]){
      const c=await connect('quota'+i,i,false);
      peers.push(c);
      await c.login(...owner.secret.split(':'));
      requireOK(c.uid===owner.uid&&(await c.sub(topic)).code<300,'quota-join');
    }
    const start=now(),jobs=[];
    for(let j=0;j<30;j++){
      for(const c of peers)jobs.push(c.req('pub',{topic,content:cmid(),head:{[CMID]:cmid()}}));
      await sleep(25);
    }
    const replies=await Promise.all(jobs);
    const elapsed=now()-start;
    const limit=30+Math.floor(elapsed/100);
    const ok=replies.filter(r=>r.code===202).length;
    const reject=replies.filter(r=>r.code===429&&r.params?.what==='rate').length;
    const rows=+sql("SELECT COUNT(*) FROM msgdedup WHERE topic='"+topic+"'");
    result.quota={elapsed,limit,ok,reject,rows,edges:peers.map(c=>c.edge)};
    requireOK(ok>=30&&ok<=limit&&reject>0&&rows===ok&&ok+reject===jobs.length,'quota-total');
  }finally{owner.close();peers.forEach(c=>c.close());}
}
