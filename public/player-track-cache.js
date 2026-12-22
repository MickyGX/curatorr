// Deliberately memory-only. This is a bounded rolling cache, not offline downloads.
export function createTrackCache({fetch,URL=globalThis.URL,maxBytes=16*1024*1024,maxTrackBytes=8*1024*1024,onChange=()=>{}}){
 const entries=new Map();let bytes=0,pinned='',pending=null,generation=0,message='Cache ready',retaining=false;
 const status=()=>({bytes,tracks:entries.size,pending:pending?.key||'',message,limit:maxBytes,persistent:false});
 const tell=()=>onChange(status());
 function drop(key){const value=entries.get(key);if(!value)return;URL.revokeObjectURL(value.url);bytes-=value.bytes;entries.delete(key);}
 function cancel(){generation++;const wasPending=!!pending;pending?.controller.abort();pending=null;if(wasPending){message=entries.size?'Cached tracks ready':'Cache ready';tell();}}
 return {status,pin(key){const next=String(key||'');if(retaining&&next!==pinned){drop(pinned);retaining=false;}pinned=next;if(pending?.key===pinned)cancel();},get(key){const value=entries.get(String(key));if(!value)return '';entries.delete(String(key));entries.set(String(key),value);return value.url;},cancel,
  clear({keepPinned=false}={}){cancel();for(const key of entries.keys())if(!keepPinned||key!==pinned)drop(key);retaining=keepPinned&&entries.has(pinned);if(!keepPinned)pinned='';message=retaining?'Upcoming cache cleared; current audio kept until it finishes':'Cache cleared';tell();},
  async warm(key){key=String(key||'');if(!/^\d{1,20}$/.test(key)||entries.has(key)||pending?.key===key)return;cancel();const token=generation,controller=new AbortController();pending={key,controller};message='Preparing next track';tell();let reader;
   try{const response=await fetch('/api/player/stream/'+encodeURIComponent(key),{signal:AbortSignal.any([controller.signal,AbortSignal.timeout(20000)]),cache:'no-store'});if(!response.ok||response.status!==200||!response.body)throw Error('Preparation unavailable');const size=Number(response.headers.get('content-length')),mime=response.headers.get('content-type')||'';if(!mime.startsWith('audio/')||size>maxTrackBytes)throw Error('Next track streams normally (cache size limit)');
    reader=response.body.getReader();let total=0;const chunks=[];for(;;){const {done,value}=await reader.read();if(done)break;total+=value.byteLength;if(total>maxTrackBytes)throw Error('Next track streams normally (cache size limit)');chunks.push(value);}if(token!==generation||controller.signal.aborted)return;
    for(const old of entries.keys()){if(bytes+total<=maxBytes)break;if(old!==pinned)drop(old);}if(bytes+total>maxBytes)throw Error('Next track streams normally (cache full)');
    const blob=new Blob(chunks,{type:mime});entries.set(key,{bytes:total,url:URL.createObjectURL(blob)});bytes+=total;message='Next track ready';
   }catch(error){if(token===generation&&error.name!=='AbortError')message=error.message||'Next track will stream normally';}
   finally{controller.abort();await reader?.cancel().catch(()=>{});if(token===generation){pending=null;tell();}}
  }
 };
}
