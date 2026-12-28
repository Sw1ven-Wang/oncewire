// Count actual peer forwards so neither workload can silently run locally.
import {cmid, CMID, group, quantile, sleep, user, until} from '../tests/lib/tn.mjs';
import {appendFileSync} from 'node:fs';
const [build,round]=process.argv.slice(2);
const url=i=>'http://127.0.0.1:'+(+process.env.PORT0+i);
const forwarded=async i=>{
  const metrics=await (await fetch('http://127.0.0.1:'+(6574+i)+'/metrics')).text();
  return +metrics.match(/^tinode_cluster_forwards_total (\d+)$/m)[1];
};
const [first,other,owner,second]=await Promise.all(['alice','bob','carol','alice'].map((s,i)=>user(s,url(i===3?1:i))));
async function run(kind,sender,edge,topic,receiver){
  const started=Date.now(), rate=50, seconds=6, count=seconds*rate;
  const send=async()=>{
    const t=performance.now();
    const r=await sender.req('pub',{topic,content:'x'.repeat(200),head:{[CMID]:cmid()}}).catch(()=>null);
    return {ms:performance.now()-t,code:r?.code,seq:r?.params?.seq};
  };
  for(let i=0;i<30;i++){await send();await sleep(18);}
  const start=await forwarded(edge);
  const jobs=[],zero=performance.now();
  for(let i=0;i<count;i++){
    const delay=zero+i*1000/rate-performance.now();
    if(delay>0) await sleep(delay);
    jobs.push(send());
  }
  const rows=await Promise.all(jobs);
  const ms=performance.now()-zero;
  const accepted=rows.filter(x=>x.code===202&&x.seq);
  const values=accepted.map(x=>x.ms);
  const forwards=(await forwarded(edge))-start;
  const stats={build,round:+round,kind,edge,started,ms,rate,seconds,count,forwards,
    accepted:accepted.length,rejected:rows.filter(x=>x.code>=400).length,unknown:rows.filter(x=>!x.code).length,
    percentiles:[.5,.95,.99].map(p=>+quantile(values,p).toFixed(3)),rss:process.resourceUsage().maxRSS};
  await until(()=>receiver.data.some(x=>x.seq===accepted.at(-1)?.seq&&x.topic===(kind==='hot'?topic:sender.uid)));
  appendFileSync(process.env.EVIDENCE,JSON.stringify(stats)+'\n');
  if(accepted.length!==count||forwards<count)throw Error("invalid measurement");
}
try{
  const topic=await group(owner,[first,other]);
  await run('hot',first,0,topic,other);
  await first.sub(other.uid);await other.sub(first.uid);await second.sub(other.uid);
  await sleep(200);
  const before=await forwarded(0);
  for(let i=0;i<3;i++)await first.req('pub',{topic:other.uid,content:'seed',head:{[CMID]:cmid()}});
  const remote=(await forwarded(0))-before>=3;
  await run('private',remote?first:second,remote?0:1,other.uid,other);
} finally{
  for(const c of [first,other,owner,second]) c.close();
}
