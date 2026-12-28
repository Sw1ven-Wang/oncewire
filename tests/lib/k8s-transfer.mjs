import {randomBytes} from 'node:crypto';
import {API_KEY, CMID, cmid, sleep, until} from './tn.mjs';
import {base, backend, connect, now, requireOK, sha} from './k8s.mjs';

// Keep a streamed HTTP request on A while a second client is still delivering
// a buffered chunk to nginx. The latter resumes by asking B what is missing.
export async function transfers(topic, result) {
  const a = await connect('alice',0);
  const headers = n => ({Cookie:'im_start='+n, 'X-Tinode-APIKey':API_KEY, 'X-Tinode-Auth':'Token '+a.token});
  const size = 4*1024*1024, file = randomBytes(size+6092), part = file.subarray(0,size);
  const api = '/v0/file/chunked/';
  result.sha256 = sha(file);
  result.bytes = file.length;
  result.routes = [];
  const call = async (node, path, args = {}) => {
    const response = await fetch(base+path, {...args,headers:{...headers(node),...args.headers},
      signal:AbortSignal.timeout(35000)});
    const edge = backend(response.headers.get('x-im-backend'));
    result.routes.push([now(),args.method || 'GET',edge,response.status]);
    requireOK(edge === node && response.ok,'file-route');
    if (path.includes('/file/s/')) {
      requireOK(file.equals(Buffer.from(await response.arrayBuffer())),'file-bytes');
      return;
    }
    return (await response.json()).ctrl.params;
  };
  const start = async () => api+(await call(0,api,{method:'POST',headers:{'Content-Type':'application/json'},
    body:JSON.stringify({topic,name:'payload.bin',size:file.length,mime:'application/octet-stream',
      sha256:result.sha256,key:cmid()})})).id;
  const put = (node,path,i,chunk) => call(node,path+'/'+i,{method:'PUT',
    headers:{'X-Chunk-SHA256':sha(chunk)},body:chunk});
  const first = await start();
  await put(0,first,0,part);
  await put(0,first,1,file.subarray(size));
  const oldURL = (await call(0,first+'/complete',{method:'POST'})).url;
  await call(1,oldURL);
  result.before = true;

  const second = await start();
  const form = new FormData();
  form.append('id','1');
  form.append('topic',topic);
  form.append('file',new Blob([file]),'blob.bin');
  const request = new Request(base, {method:'POST',body:form});
  const multipart = Buffer.from(await request.arrayBuffer());
  let release;
  const gate = new Promise(resolve => {release=resolve;});
  async function* held(bytes, key) {
    yield bytes.subarray(0,bytes.length/2);
    result[key] = now();
    await gate;
    yield bytes.subarray(bytes.length/2);
  }
  const slow = call(0,'/v0/file/u/',{method:'POST',duplex:'half',body:held(multipart,'streamStart'),
    headers:{'Content-Type':request.headers.get('content-type'),'Content-Length':String(multipart.length)}})
    .then(r => {result.streamEnd=now();return r.url;}).catch(()=>null);
  const chunk = fetch(base+second+'/0',{method:'PUT',duplex:'half',headers:{...headers(0),
    'X-Chunk-SHA256':sha(part),'Content-Length':String(size)},body:held(part,'chunkStart'),
    signal:AbortSignal.timeout(35000)}).then(async response => {
    result.chunkEnd = now();
    result.chunkStatus = response.status;
    result.chunkEdge = backend(response.headers.get('x-im-backend'));
    await response.arrayBuffer();
  }).catch(()=>{result.chunkStatus = 0;});
  await until(()=>result.streamStart && result.chunkStart);
  await sleep(160);
  return {cancel() {release(); a.close();}, async finish(fault) {
    try {
      await sleep(4500);
      result.release = now();
      release();
      const [url] = await Promise.all([slow,chunk]);
      requireOK(url,'stream-upload');
      await fault;
      await call(1,oldURL);
      await call(1,url);
      const progress = await call(1,second);
      result.present = progress.received;
      for (const i of [0,1]) {
        if (!result.present.includes(i)) await put(1,second,i,file.subarray(i*size,(i+1)*size));
      }
      const done = await call(1,second+'/complete',{method:'POST'});
      await call(1,done.url);
      result.after = true;
    } finally {a.close();}
  }};
}

export async function pagination(topic, ledger, limit, result) {
  let reader = await connect('bob',0);
  requireOK((await reader.sub(topic)).code < 400,'initial-history');
  const rows = new Set();
  result.pages = [];
  result.disconnects = 0;
  let before = limit+1;
  const deadline = now()+85000;
  try {
    while (before > 1 && now()<deadline) {
      if (reader.closed) {
        result.disconnects++;
        await sleep(1200);
        try {reader=await connect('bob');} catch {continue;}
      }
      const from = reader.data.length;
      const r = await reader.req('get',{topic,what:'data',data:{before,limit:4}},1400).catch(()=>null);
      if (!r || r.code>=400) {
        if (!reader.closed) await reader.sub(topic).catch(()=>{});
        await sleep(150);
        continue;
      }
      const batch = reader.data.slice(from).filter(m => m.seq<before && m.seq>=before-4);
      for (const m of batch) {
        requireOK(ledger.get(m.head?.[CMID])?.seq === m.seq,'history-identity');
        rows.add(m.seq);
      }
      result.pages.push([now(),reader.edge,before,batch.length]);
      while (rows.has(before-1)) before--;
      await sleep(96);
    }
    result.distinct = rows.size;
    requireOK(rows.size === limit && result.disconnects>0,'page-count');
  } finally {reader.close();}
}
