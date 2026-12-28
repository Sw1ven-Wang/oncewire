import {signup, CMID, cmid, until} from './tn.mjs';
import {base, sql, kube, requireOK} from './k8s.mjs';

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
    const r = await a.pub(b.uid,cmid(),{[CMID]:key});
    requireOK(r.code === 202 && r.params?.seq,'pair-publish');
    await until(() => {
      const row = sql("SELECT COUNT(*),SUM(o.publishedat IS NOT NULL),SUM(o.plannedat IS NOT NULL)"+
        " FROM notify_outbox o JOIN messages m ON m.id=o.msgid JOIN msgdedup d ON d.topic=o.topic"+
        " AND d.seqid=m.seqid WHERE m.notifyroute=1 AND o.recipient="+id+" AND d.cmid='"+key+"'");
      result.outbox = row.split('\t').map(Number);
      const seen = JSON.parse(kube(['exec','receiver','--','wget','-qO-','http://127.0.0.1:6062/records'])) || [];
      result.deliveries = seen.filter(v => !v.legacy && v.result==='accepted').length;
      return row==='1\t1\t1' && result.deliveries>0;
    },30000,'notified');
    result.redis = [0,1,2].map(i => {
      const text = kube(['exec','tinode-'+i+'-0','--','wget','-qO-','http://127.0.0.1:6061/metrics']);
      requireOK(/^tinode_rate_redis 1$/m.test(text),'redis');
      return +text.match(/^tinode_rate_redis_seconds_count (\d+)$/m)?.[1];
    });
    requireOK(result.redis.some(v=>v>0),'no-checks');
  } finally {a.close();b.close();}
}
