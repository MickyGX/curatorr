// Converted bytes live only in this host's memory and never enter saved queues/storage.
export function createConversion({fetch:request,URL,csrf,onChange=()=>{},limit=32*1024*1024}){
 let current=null,controller=null,generation=0,state={phase:'original',key:'',message:'Original stream'};
 const snapshot=()=>({...state});
 const emit=(phase,key,message)=>{state={phase,key,message};onChange(snapshot());};
 function clear(){generation++;controller?.abort();controller=null;if(current)URL.revokeObjectURL(current.url);current=null;emit('original','','Original stream');}
 return {
  snapshot,
  source:key=>current&&current.key===key?current.url:null,
  select(key){if(state.key&&state.key!==key)clear();},
  clear,
  async prepare(key){
   if(current?.key===key)return current.url;
   clear();const token=generation;controller=new AbortController();emit('preparing',key,'Preparing MP3 · this track only…');
   let reader;
   try{
    const response=await request('/api/player/convert/'+encodeURIComponent(key),{method:'POST',headers:{'Content-Type':'application/json','X-CSRF-Token':csrf()},body:JSON.stringify({_csrf:csrf()}),signal:controller.signal});
    if(!response.ok){let message='Plex conversion could not be prepared.';try{message=(await response.json()).error||message;}catch{}throw Error(message);}
    if(!response.body||!response.headers.get('content-type')?.startsWith('audio/mpeg')||Number(response.headers.get('content-length'))>limit)throw Error('Converted audio exceeds the supported preparation limit.');
    reader=response.body.getReader();let bytes=0;const chunks=[];for(;;){const item=await reader.read();if(item.done)break;bytes+=item.value.byteLength;if(bytes>limit)throw Error('Converted audio exceeds the 32 MB preparation limit.');chunks.push(item.value);}
    if(token!==generation)return null;
    current={key,url:URL.createObjectURL(new Blob(chunks,{type:'audio/mpeg'}))};emit('ready',key,'MP3 conversion · target 192 kbps · temporary memory');return current.url;
   }catch(error){if(token===generation&&error.name!=='AbortError')emit('error',key,error.message);return null;}
   finally{await reader?.cancel().catch(()=>{});if(token===generation)controller=null;}
  }
 };
}
