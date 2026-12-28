// Keep an in-flight part and a completed, hash-verified file in the same snapshot.
import {createHash} from 'node:crypto';
import {readFileSync,writeFileSync} from 'node:fs';
import {API_KEY,cmid,group,user} from './lib/tn.mjs';

const mode=process.argv[2];
const base=process.env.BASE||'http://127.0.0.1:6551';
const path='.run/k8s/chunk-replay';
const api='/v0/file/chunked/',size=4*1024*1024;
const bytes=Buffer.alloc(size+137,31);
const digest=b=>createHash('sha256').update(b).digest('hex');
const a=await user('alice',base);
async function call(url,options={}){
  const r=await fetch(base+url,{...options,signal:AbortSignal.timeout(30000),
    headers:{'X-Tinode-APIKey':API_KEY,'X-Tinode-Auth':'Token '+a.token,...options.headers}});
  if(!r.ok)throw Error('transfer status '+r.status);
  if(url.startsWith(api))return (await r.json()).ctrl.params;
  if(!bytes.equals(Buffer.from(await r.arrayBuffer())))throw Error('digest mismatch');
}
async function part(url,i){
  const body=bytes.subarray(i*size,(i+1)*size);
  await call(url+'/'+i,{method:'PUT',body,headers:{'X-Chunk-SHA256':digest(body)}});
}
async function complete(url){
  await part(url,1);
  const done=await call(url+'/complete',{method:'POST'});
  await call(done.url);
  return done.url;
}
try{
  if(mode==='stage'){
    const topic=await group(a,[]);
    const start=async()=>api+(await call(api,{method:'POST',headers:{'Content-Type':'application/json'},
      body:JSON.stringify({name:'payload.bin',topic,mime:'application/octet-stream',size:bytes.length,
        key:cmid(),sha256:digest(bytes)})})).id;
    const first=await start();
    await part(first,0);
    const done=await complete(first);
    const active=await start();
    await part(active,0);
    writeFileSync(path,JSON.stringify({done,active}),{mode:0o600});
  }else if(mode==='replay'){
    const {done,active}=JSON.parse(readFileSync(path));
    await call(done);
    const state=await call(active);
    if(state.received.join()!=='0')throw Error('missing staged part');
    await complete(active);
  }else throw Error('unknown operation');
  console.log(JSON.stringify({at:Date.now(),mode,completed:1,stagedBytes:size,sha256:digest(bytes)}));
}finally{a.close();}
