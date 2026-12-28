import assert from 'node:assert/strict';
import {quantile} from './tn.mjs';

const sum=(xs,f)=>xs.reduce((n,x)=>n+f(x),0);
const maxGap=times=>Math.max(0,...times.slice(1).map((v,i)=>v-times[i]));
const attemptsOf=rows=>rows.flatMap(m=>m.attempts).sort((a,b)=>a.at-b.at);
const equal=(actual,expected,name)=>assert.deepEqual(actual,expected,name);
const positive=v=>Number.isSafeInteger(v)&&v>0;
const edges=[0,1,2];

function admission(run,rows) {
  const attempts=attemptsOf(rows);
  const n=code=>attempts.filter(a=>a.code===code).length;
  const counts=Object.fromEntries([...new Set(attempts.map(a=>a.code))].map(c=>[c||'unanswered',n(c)]));
  let admitted=0,checked=0;
  for(const i of edges) {
    const batch=attempts.filter(a=>a.edge===i);
    const prev=run.metricsStart[i], end=run.metricsEnd[i];
    const old=i===run.target && run.retiring;
    const delta=k=>end[k]-prev[k]+(old?old[k]:0);
    const rate=batch.filter(a=>a.code===429).length;
    const ok=batch.filter(a=>a.code===202).length;
    // In this drill 409 (not attached) and 502 (partitioned at dispatch)
    // precede admission. The observed 503s come after enqueue. Fail if that
    // attribution doesn't balance; don't silently count every non-429.
    const afterGate=ok+batch.filter(a=>a.code===503).length;
    const unanswered=batch.filter(a=>!a.code).length;
    equal(delta('rate'),rate,'429-count');
    assert(delta('admit')>=afterGate && delta('admit')<=afterGate+unanswered,'admission-count');
    equal(delta('admit'),delta('enqueued'),'enqueue-count');
    equal(delta('calls'),delta('admit')+rate,'redis-call-count');
    if(old) {
      const before=batch.filter(a=>a.at<=old.at);
      equal(before.filter(a=>a.code===202).length,old.admit-prev.admit,'old-pod-confirmations');
      assert(before.every(a=>a.end<=old.at),'inflight-at-scrape');
    }
    checked+=delta('calls');
    admitted+=delta('admit');
  }
  equal(run.redisEnd.gets-run.redisStart.gets,checked,'redis-reads');
  equal(run.redisEnd.sets-run.redisStart.sets,admitted,'redis-debits');
  const limit=30+Math.floor((run.redisEnd.us-run.redisStart.us)/100000);
  assert(admitted<=limit,'quota-bound');
  // Bound every interval of known debits, including retries and the 503s
  // above. A request cannot debit before send or after its response.
  const charged=attempts.filter(a=>a.code===202||a.code===503);
  for(const first of charged) {
    let last=0,count=0;
    for(const a of charged) if(a.at>=first.at) {
      last=Math.max(last,a.end);
      assert(++count<=30+Math.floor((last-first.at+1)/100),'sliding-bound');
    }
  }
  assert(rows.some(m=>m.attempts.some(a=>a.replay&&a.dup&&a.edge!==m.edge)),'missing-dedup-probe');
  const windows=[];
  for(const to of ['Bob','Carol']) {
    const stream=attemptsOf(rows.filter(m=>m.to===to));
    let through=0;
    for(const a of stream) {
      if([202,429].includes(a.code) || a.at<=through)continue;
      const next=stream.find(s=>s.at>a.at && s.code===202 && !s.dup);
      assert(next,'unclosed-refusal-window');
      through=next.end;
      windows.push([a.at,through,to]);
    }
  }
  return {counts,admitted,checked,limit,windows,denied:attempts.filter(a=>a.code>=400).length,
    duplicateAcks:charged.filter(a=>a.dup).length,stopMs:Math.max(0,...windows.map(([a,b])=>b-a))};
}

function broker(run,rows) {
  for(const s of [run.kafkaStart,run.kafkaEnd]) {
    equal(s.state,'Stable','consumer-health');
    equal(s.members,1,'consumer-members');
    equal(s.end.length,6,'partition-count');
    equal(s.end,s.committed,'consumer-lag');
  }
  const records=rows.flatMap(r=>r.kafka);
  for(let p=0;p<6;p++) {
    const part=records.filter(v=>v.partition===p).map(v=>v.offset).sort((a,b)=>a-b);
    equal(part.length,run.kafkaEnd.end[p]-run.kafkaStart.end[p],'kafka-row-count');
    assert(part.every((v,i)=>v===run.kafkaStart.end[p]+i),'broker-offset-gap');
  }
  if(run.held) {
    const held=run.heldKafka;
    equal(held.committed,run.kafkaStart.committed,'consumer-moved-during-pause');
    assert(held.state==='Empty' && held.members===0,'worker-still-in-group');
    assert(held.end.some((v,i)=>v>held.committed[i]),'no-kafka-backlog');
    assert(!run.held.planned && run.held.published>0 && run.held.open===run.held.total,'not-paused');
    assert(run.worker[1].sameUnreadyWorker,'worker-replaced');
    assert(rows.every(r=>r.planned>=run.worker[1].at),'premature-consumption');
  }
  return records.length-rows.length;
}

function message(r) {
  assert(positive(r.row)&&r.row===r.outbox && positive(r.seq) && positive(r.written),'database-missing');
  assert(r.at===r.attempts[0]?.at && r.edge===r.attempts[0].edge,'first-attempt');
  assert(r.attempts.every(a=>edges.includes(a.edge) && positive(a.at) && a.end>=a.at &&
    [0,202,409,429,502,503].includes(a.code) && !a.quotaUnavailable),'invalid-attempt');
  const acks=r.attempts.filter(a=>a.code===202);
  assert(positive(r.ack) && acks[0]?.end===r.ack && r.attempts.at(-1).code===202,'unknown');
  assert(acks.every((a,i)=>a.seq===r.seq && (i===0||a.dup)),'wrong-sequence');
  assert(positive(r.published) && positive(r.planned) && positive(r.created) && positive(r.task.finished),'unfinished');
  assert(r.kafka.length && r.kafka.every(k=>k.partition===r.shard && positive(k.at)),'missing-kafka');
  const raw=r.deliveries.filter(x=>x.result==='accepted');
  // The idempotent receipt index must not hide two actual positive replies.
  assert(r.accepted.length<=1 && raw.length<=1,'duplicate-acceptance');
  equal(r.accepted,raw.length?[raw[0].at]:[],'receipt-log');
  assert(r.deliveries.every(x=>positive(x.at)&&typeof x.silent==='boolean'),'delivery-detail');
  if(r.task.state==='accepted') {
    assert(raw.length>0 && r.task.attempts===r.deliveries.length,'missing-delivery');
  } else {
    assert(r.to==='Bob' && r.task.state==='skipped' && r.task.reason==='read' && !r.deliveries.length,'unexpected-skip');
  }
  if(r.to==='Carol') {
    assert(!r.online && !r.frames && !r.paint && r.accepted.length===1 && raw.every(x=>!x.silent),'offline-delivery');
  } else {
    assert(r.to==='Bob' && r.frames?.length && r.frames.every(positive) && positive(r.paint?.at),'bob-missing');
    assert(!r.online || r.deliveries.every(x=>x.silent),'online-alert');
  }
}

export function audit(run,rows) {
  assert(!run.error && rows.length===run.issued && rows.length>0,'missing-row');
  const n=rows.length;
  for(const key of ['id','row'])equal(new Set(rows.map(m=>m[key])).size,n,'duplicate-'+key);
  for(const k of ['messages','keys'])equal(run.after[k]-run.before[k],n,'extra-'+k);
  for(const k of ['outbox','tasks'])equal(run.after[k],n,'extra-'+k);
  assert(rows.every(r=>r.row>run.before.last && r.row<=run.after.last),'database-range');
  assert(!run.cleanStart.open && !run.cleanEnd.open && run.samples.at(-1).total===n && !run.samples.at(-1).open,'backlog');
  rows.forEach(message);
  for(const to of ['Bob','Carol']) {
    const part=rows.filter(m=>m.to===to).sort((a,b)=>a.seq-b.seq);
    for(const edge of edges)assert(part.some(r=>r.edge===edge && r.attempts[0].code===202),'missing-edge');
    assert(part.every((m,i)=>m.seq===i+1 && (!i || (m.row>part[i-1].row &&
      m.kafka[0].offset>part[i-1].kafka[0].offset && m.shard===part[i-1].shard))),'conversation-gap');
  }
  equal(run.receiverRequests,sum(rows,m=>m.deliveries.length),'extra-delivery');
  equal(run.inbox,sum(rows,m=>m.accepted.length),'extra-acceptance');
  const kafkaRepeats=broker(run,rows);
  const rate=admission(run,rows);
  const bob=rows.filter(m=>m.to==='Bob').sort((a,b)=>a.seq-b.seq);
  const carol=rows.filter(m=>m.to==='Carol');
  const {browser,dom}=run;
  equal(dom,{shown:bob.length,missing:0,bad:0,duplicates:0,outOfOrder:false},'dom');
  equal(browser.frames,sum(bob,m=>m.frames.length),'extra-browser-frame');
  assert(bob.every((m,i)=>m.paint.order===i+1),'render-order');
  assert(bob.every(m=>m.frames.length===1),'frame-repeat');
  // MessageGetAll returns history newest first. Check the wire order of
  // live messages separately and require ascending DOM order for both.
  const resub=browser.subscriptions.find(([t,k])=>t>=browser.closes[0] && k<300);
  const duringGap=m=>resub && m.written>=browser.closes[0] && m.written<=resub[0];
  if(browser.sequence) {
    equal(browser.sequence.toSorted((a,b)=>a-b),bob.map(m=>m.seq),'frame-sequences');
    const history=new Set(browser.history.flat());
    for(const page of browser.history) {
      equal(browser.sequence.filter(seq=>page.includes(seq)),page,'history-response');
    }
    const live=browser.sequence.filter(seq=>!history.has(seq));
    assert(live.every((s,i)=>!i || s>live[i-1]),'live-frame-order');
  } else {
    // Early captures have millisecond times only, without history replies.
    const live=bob.filter(m=>!duringGap(m));
    assert(live.every((m,i)=>!i || m.frames[0]>=live[i-1].frames[0]),'live-frame-order');
  }
  const offline=bob.filter(m=>m.deliveries.some(d=>!d.silent));
  const replacing=['replace','joint'].includes(run.scenario);
  const pausing=['pause','joint'].includes(run.scenario);
  const bursting=['quota','joint'].includes(run.scenario);
  equal(!!run.held,pausing,'pause-coverage');
  equal(!!rate.counts[429],bursting,'rate-coverage');
  if(bursting)assert(rows.filter(m=>m.burst).length===45 && run.burstEnd-run.burstStart<1400,'burst');
  if(replacing) {
    const start=run.fault[0],done=run.fault.at(-1);
    const target='tinode-'+run.target+'-0';
    equal(run.changed,[target],'wrong-pods');
    assert(start.target===target && start.mode==='delete' && done.uidChanged && done.drainSeen && done.signalSeen,'graceful');
    assert(browser.routes[0]===run.target && browser.routes.length>=2 && browser.closes.length>=1,'browser-reconnect');
    assert(start.at<run.senderClosed && run.senderClosed<run.senderRejoined && run.caughtUp.through>0,'sender-reconnect');
    assert(resub && resub[0]<=run.caughtUp.at,'missing-browser-subscription');
    assert(offline.every(m=>!m.online && duringGap(m)),'unexpected-bob-alert');
    if(pausing)assert(run.worker[0].at<start.at && run.worker[1].at>=run.caughtUp.at && run.worker[1].at>done.at,'fault-order');
  } else {
    assert(!run.changed.length && !browser.closes.length && !offline.length && !rate.stopMs,'interrupted-control');
  }
  const delays=rows.map(m=>m.ack-m.at);
  const receipts=carol.map(m=>m.accepted[0]-m.created);
  const cleared=pausing?run.samples.find(s=>s.at>=run.worker[1].at && !s.open):null;
  return {rows:n,bob:bob.length,carol:carol.length,unknown:0,...rate,
    ackP95:quantile(delays,.95),ackMax:Math.max(...delays),
    gapMs:maxGap(bob.map(m=>m.frames[0]).sort((a,b)=>a-b)),notifyMs:Math.max(...receipts),
    bobAlerts:offline.length,bobDetached:bob.filter(m=>!m.online).length,
    bobSilent:bob.filter(m=>m.accepted.length).length-offline.length,
    frameReplays:browser.frames-bob.length,kafkaRepeats,
    repeatDeliveries:rows.filter(m=>m.deliveries.length>1).map(m=>[m.id,m.deliveries.length]),
    peak:Math.max(...run.samples.map(s=>s.open),run.held?.open||0),
    clearMs:cleared?cleared.at-run.worker[1].at:null,
    durationMs:run.finished-run.started};
}
