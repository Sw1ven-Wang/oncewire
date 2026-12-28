// Same end-to-end checks on local containers and through the kind gateway.
import {randomBytes} from 'node:crypto';
import {appendFileSync} from 'node:fs';
import {API_KEY, CMID, cmid, group, until, user, sql, Client} from './lib/tn.mjs';
const [kind, row, owner, proxy, blocked] = process.argv.slice(2);
const lab = kind==='kind' ? await import('./lib/k8s.mjs') : null;
const output = {kind,row,started:Date.now(),owner:+owner,proxy:+proxy,isolated:blocked==null?null:+blocked};
const clients = [];
const url = n => lab?.base || 'http://127.0.0.1:'+(+process.env.PORT0 + +n);
const requireOK = (b,why) => {if (!b) throw Error(why);};
const query = lab ? lab.sql : q => sql(q,process.env.PROJECT);
async function login(name,n) {
  const c=lab ? await lab.connect(name,+n) : await user(name,url(n));
  clients.push(c);
  return c;
}
try {
  if (!lab && blocked!=null) {
    const x = new Client(url(blocked),'excluded');
    clients.push(x);
    output.directHi = (await x.connect()).code;
    requireOK(output.directHi >= 400,'isolation');
  }
  const a=await login('alice',owner), b=await login('bob',proxy);
  const topic=await group(a,[b]);
  requireOK(/^grp[A-Za-z0-9_-]+$/.test(topic),'group');
  const id=cmid();
  const pub=async(c,text,head={})=>{
    const r=await c.pub(topic,text,{[CMID]:cmid(),...head});
    requireOK(r.code===202&&r.params?.seq,'publish');
    return r.params;
  };
  const sent=await pub(a,'original',{[CMID]:id});
  const alternate=await login('alice',proxy);
  requireOK((await alternate.sub(topic)).code<300,'alternate');
  const dup=await pub(alternate,'original',{[CMID]:id});
  requireOK(dup.dup && dup.seq===sent.seq,'dedup');
  output.duplicate=dup.seq;
  const back=await pub(b,'reply');
  await until(()=>a.data.some(x=>x.topic===topic&&x.seq===back.seq)&&b.data.some(x=>x.topic===topic&&x.seq===sent.seq));
  output.both=true;
  const body='x'.repeat(16500);
  for(let i=0;i<11;i++) await pub(a,body+i);
  const history=(await b.history(topic,{limit:80})).sort((x,y)=>x.seq-y.seq);
  output.history=history.map(x=>[x.seq,x.content?.length]);
  requireOK(history.length===13 && history.every((x,i)=>x.seq===i+1 && (i<2||x.content===body+(i-2))),'batch');
  output.batchBytes=body.length*11;
  const edit=await pub(a,'edited',{replace:':1'});
  await until(()=>b.data.find(x=>x.topic===topic&&x.seq===edit.seq&&x.head?.replace===':1'));
  b.note(topic,'read',edit.seq);
  await until(async()=> (await b.req('get',{topic,what:'desc'})).desc?.read===edit.seq);
  output.editRead=edit.seq;
  const del=await a.req('del',{topic,what:'msg',hard:true,delseq:[{low:2}]});
  requireOK(del.code<300,'withdraw');
  const after=await b.history(topic,{limit:80});
  requireOK(after.length===13 && !after.some(x=>x.seq===2),'withdraw-history');
  output.withdraw=true;
  const file=randomBytes(65536);
  const form=new FormData();
  form.append('id','1');form.append('topic',topic);form.append('file',new Blob([file]),'matrix.bin');
  const headers=(c,n)=>({'X-Tinode-APIKey':API_KEY,'X-Tinode-Auth':'Token '+c.token,Cookie:'im_start='+n});
  const upload=await fetch(url(proxy)+'/v0/file/u/',{method:'POST',headers:headers(b,proxy),body:form});
  const link=(await upload.json()).ctrl?.params?.url;
  requireOK(link&&(!lab||lab.backend(upload.headers.get('x-im-backend'))===+proxy),'upload');
  const attached=await b.req('pub',{topic,head:{[CMID]:cmid()},content:{txt:' ',fmt:[{at:-1,len:0,key:0}],
    ent:[{tp:'EX',data:{mime:'application/octet-stream',name:'matrix.bin',ref:link,size:file.length}}]}},5000,{attachments:[link]});
  requireOK(attached.code===202,'link-file');
  const download=await fetch(url(owner)+link,{headers:headers(a,owner)});
  output.attachmentStatus=download.status;
  requireOK(file.equals(Buffer.from(await download.arrayBuffer()))&&(!lab||lab.backend(download.headers.get('x-im-backend'))===+owner),'attachment');
  output.fileBytes=file.length;
  output.count=query("SELECT COUNT(*),COUNT(DISTINCT seqid) FROM msgdedup WHERE topic='"+topic+"' AND cmid='"+id+"'").split('\t').map(Number);
  requireOK(output.count.join()==='1,1','sql');
  output.ok=true;
} catch(e){
  output.error=/^[a-z-]+$/.test(e.message)?e.message:e.name;
  output.line=e.stack?.match(/roll-matrix.mjs:\d+/)?.[0];
  process.exitCode=1;
} finally {
  clients.forEach(c=>c.close());
  output.ms=Date.now()-output.started;
  if(process.env.EVIDENCE)appendFileSync(process.env.EVIDENCE,JSON.stringify(output)+'\n');
  console.log(JSON.stringify(output));
}
