// Keep only a private fixture in the checkout-owned lab directory.
import {readFileSync,writeFileSync} from 'node:fs';
import {cmid,CMID,user,group} from './lib/tn.mjs';
const [action]=process.argv.slice(2);
const base=process.env.BASE||'http://127.0.0.1:6551';
const path='.run/k8s/rollback-fixture';
const a=await user('alice',base),b=await user('bob',base);
const check=(v)=>{if(!v)throw Error('data mismatch');};
try{
  const obj=action==='seed'?{topic:await group(a,[b]),id:cmid(),value:cmid()}:JSON.parse(readFileSync(path));
  if(action!=='seed'){check((await a.sub(obj.topic)).code<300);check((await b.sub(obj.topic)).code<300);}
  const send=async()=>a.pub(obj.topic,obj.value,{[CMID]:obj.id});
  if(action==='seed'){
    check((await send()).params.seq===1);
    writeFileSync(path,JSON.stringify(obj),{mode:0o600});
  }
  check((await b.history(obj.topic)).some(d=>d.content===obj.value&&d.seq===1));
  const r=await send();
  check(r.code===202&&r.params.dup&&r.params.seq===1);
  if(action==='legacy'){
    const one=await a.pub(obj.topic,cmid(),{[CMID]:cmid()});
    check(one.code===202&&one.params.seq===2);
    check((await b.history(obj.topic)).length===2);
    check((await a.req('del',{topic:obj.topic,what:'msg',hard:true,delseq:[{low:2}]})).code===200);
  }
  check((await b.history(obj.topic)).length===1);
  console.log(JSON.stringify({action,at:Date.now(),read:true,duplicate:true,writeDelete:action==='legacy'}));
}finally{a.close();b.close();}
