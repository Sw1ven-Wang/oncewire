// Recheck previous steps after the last node returns, including any late delivery.
import {readFileSync} from 'node:fs';
import {kube,sql,requireOK,now} from './lib/k8s.mjs';
const steps=readFileSync(process.argv[2],'utf8').trim().split('\n').map(s=>JSON.parse(s));
requireOK(steps.length===3&&steps.every(s=>s.scenario==='combined'&&s.ok),'incomplete');
const start=steps[0].started,end=steps[2].started+steps[2].ms;
requireOK(Number.isSafeInteger(start)&&Number.isSafeInteger(end),'bad-time');
const records=JSON.parse(kube(['exec','receiver','--','wget','-qO-','http://127.0.0.1:6062/records']));
const result=sql("SELECT CONCAT(o.instance,'/',o.seqid),COUNT(t.msgid),SUM(t.state='accepted') "+
  "FROM notify_outbox o LEFT JOIN notify_tasks t ON t.msgid=o.msgid "+
  "WHERE UNIX_TIMESTAMP(o.createdat)*1000 BETWEEN "+start+" AND "+end+" GROUP BY o.msgid ORDER BY o.msgid");
const counts=result.split('\n').map(line=>{
  const [key,n,ok]=line.split('\t');
  return [+n,+ok,records.filter(v=>v.event===key&&!v.legacy&&v.result==='accepted').length];
});
console.log(JSON.stringify({start,end,verified:now(),counts}));
requireOK(counts.length===3&&counts.every(v=>v.join()==='1,1,1'),'late-notification');
