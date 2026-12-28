// Reconstruct a write gap only from the observed events on the three replicas.
// Do not subtract a fixed lease from command-to-ack latency.
import {requireOK} from './k8s.mjs';

export function steps(r) {
  const t0 = r.events.find(v => v.event==='start').at;
  const at = event => r.events.find(v => v.event===event)?.at - t0;
  const end = r.events.find(v => v.event==='done');
  const lost = r.events.filter(v => v.event==='lost' && v.peer===2);
  const codes = r.events.filter(v => v.event==='saved');
  const after = r.acks.find(([sent])=>sent>=r.cut);
  requireOK(after && lost.length>0,'no-link-evidence');
  const reported = codes.find(e=>e.seq === after[2] && e.at >= t0+r.cut);
  requireOK(reported,'unknown-writer');
  const owner = reported.node;
  const stopped = r.kind.includes('kill') ? at('killed') : at('Cluster shut down');
  const linkLost = Math.min(...lost.map(e=>e.at-t0));
  const transition = r.events.filter(e => e.at <= reported.at && e.node === owner &&
    (e.event === 'ring' || e.event === 'listening')).at(-1);
  const lease = r.events.filter(e => e.at <= reported.at && e.node === owner && e.event === 'writable').at(-1);
  requireOK(transition && lease && lease.at >= transition.at,'missing-lease');
  const membership = transition.at-t0;
  const ready = lease.at-t0;
  const previous = r.acks.filter(([,ack])=>ack<=r.cut).at(-1)[1];
  const route = owner===2 ? 'return' : 'rehash';
  const first = after[1];
  requireOK(!r.kind.startsWith('absent') || (route==='rehash' && at('uncordon') > first), 'early-return');
  requireOK(end.uidChanged === !r.kind.startsWith('same'),'identity');
  if (r.kind.includes('kill')) {
    requireOK(end.exit === 137 && end.signalSeen === false && end.drainSeen === false,'kill-proof');
  }
  return {route,owner,previous,stop:stopped,linkLost,membership,ready,first,
    gateToStop: stopped-r.cut, stopToLoss:linkLost-stopped, lossToChange:membership-linkLost,
    changeToReady: ready-membership, readyToAck: first-ready, blocked: first-r.cut};
}
