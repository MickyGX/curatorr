import {randomUUID} from 'node:crypto';

export const isId=value=>typeof value==='string'&&/^[a-f\d]{8}(?:-[a-f\d]{4}){3}-[a-f\d]{12}$/i.test(value);
export function slskdBase(value){
 const url=new URL(String(value));
 if(!['http:','https:'].includes(url.protocol)||url.username||url.password||url.search||url.hash)throw new TypeError('Use an HTTP or HTTPS slskd URL without credentials or query parameters.');
 url.pathname=url.pathname.replace(/\/+$/,'')+'/';return url;
}
async function jsonResponse(response){
 if(response.status===204||response.status===304)return null;
 if(!response.body)return null;
 const reader=response.body.getReader(),chunks=[];let size=0;
 try{for(;;){const item=await reader.read();if(item.done)break;size+=item.value.byteLength;if(size>4*1024*1024)throw Error('slskd response exceeds the review limit. Narrow the search.');chunks.push(item.value);}const text=Buffer.concat(chunks).toString('utf8');return text?JSON.parse(text):null;}finally{await reader.cancel().catch(()=>{});}
}
export function createSlskdClient({url,apiKey,fetch:request=globalThis.fetch}){
 const base=slskdBase(url),headers={'X-API-Key':String(apiKey||''),Accept:'application/json'};
 if(!headers['X-API-Key']||/[\r\n]/.test(headers['X-API-Key']))throw TypeError('Configure the slskd API key.');
 async function call(method,path,body,signal){
  let response;try{response=await request(new URL('api/v0/'+path,base),{method,headers:{...headers,...(body?{'Content-Type':'application/json'}:{})},...(body?{body:JSON.stringify(body)}:{}),redirect:'error',signal:signal?AbortSignal.any([signal,AbortSignal.timeout(15000)]):AbortSignal.timeout(15000)});}catch(error){if(signal?.aborted)throw error;throw Error('slskd could not be reached. Check the connection; no automatic write retry was sent.');}
  if(!response.ok&&response.status!==304){await response.body?.cancel();const error=Error('slskd returned HTTP '+response.status+'.');error.status=response.status;throw error;}
  return jsonResponse(response);
 }
 const id=value=>{if(!isId(value))throw TypeError('Invalid slskd identifier.');return value;};
 return {
  status:()=>call('GET','application'),
  search:(text,searchId=randomUUID())=>call('POST','searches',{id:id(searchId),searchText:text,searchTimeout:15,fileLimit:1000,responseLimit:30,filterResponses:true}),
  searchState:searchId=>call('GET','searches/'+id(searchId)),
  responses:searchId=>call('GET','searches/'+id(searchId)+'/responses'),
  stopSearch:searchId=>call('PUT','searches/'+id(searchId)),
  enqueue:({jobId,searchId,username,files,destination})=>call('POST','transfers/downloads/batches',{id:id(jobId),...(searchId?{searchId:id(searchId)}:{}),username,files:files.map(({filename,size})=>({filename,size})),options:{destination}}),
  batch:jobId=>call('GET','transfers/downloads/batches/'+id(jobId)),
  cancel:(username,transferId)=>call('DELETE','transfers/downloads/'+encodeURIComponent(username)+'/'+id(transferId)),
 };
}
