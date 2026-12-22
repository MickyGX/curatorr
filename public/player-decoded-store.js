import {decodedBytes} from './player-transition-core.js';

export function createDecodedStore({fetch,decode,sampleRate=()=>48000,maxBytes=256*1024*1024,maxTrackBytes=128*1024*1024,maxEncodedBytes=64*1024*1024}) {
  const entries=new Map();let generation=0,pending=null,bytes=0,pins=new Set(),work=Promise.resolve();
  function prune(){for(const [key,item]of entries)if(!pins.has(key)){bytes-=item.bytes;entries.delete(key);}}
  function cancel(){generation++;pending?.abort();pending=null;}
  return {
    status:()=>({bytes,limit:maxBytes,tracks:entries.size,pending:!!pending}),
    get:key=>entries.get(String(key))?.buffer||null,
    pin(keys){pins=new Set(keys.map(String));prune();},
    cancel,
    clear(){cancel();entries.clear();bytes=0;pins.clear();},
    load(track,{signal}={}){
      const key=String(track.key);if(entries.has(key))return Promise.resolve(entries.get(key).buffer);
      cancel();const token=generation,controller=new AbortController();pending=controller;
      // decodeAudioData cannot be aborted. Serialize work so rapid edits cannot
      // start several decoders (and their large transient allocations) at once.
      const task=work.catch(()=>{}).then(async()=>{
      const combined=AbortSignal.any([controller.signal,AbortSignal.timeout(90000),...(signal?[signal]:[])]);
      let reader;
      try{
        if(token!==generation||combined.aborted)throw new DOMException('Preparation cancelled','AbortError');
        const metadata=await fetch('/api/player/info/'+encodeURIComponent(key),{signal:combined});
        if(!metadata.ok)throw Error('Audio information unavailable');const info=await metadata.json();
        const duration=Number(info.duration)/1000,channels=Number(info.channels);
        if(!(duration>0&&duration<=1200&&channels>0&&channels<=8))throw Error('Duration or channel information unavailable');
        const estimate=Math.ceil(duration*sampleRate()*channels*4*1.05);
        prune();if(estimate>maxTrackBytes||estimate+bytes>maxBytes)throw Error('Decoded audio memory limit');
        const response=await fetch('/api/player/stream/'+encodeURIComponent(key),{signal:combined,cache:'no-store'});
        if(response.status!==200||!response.body||!(response.headers.get('content-type')||'').startsWith('audio/'))throw Error('Complete audio unavailable');
        if(Number(response.headers.get('content-length'))>maxEncodedBytes)throw Error('Encoded audio size limit');
        reader=response.body.getReader();let size=0;const chunks=[];
        for(;;){const item=await reader.read();if(item.done)break;size+=item.value.byteLength;if(size>maxEncodedBytes)throw Error('Encoded audio size limit');chunks.push(item.value);}
        if(token!==generation||combined.aborted)throw new DOMException('Preparation cancelled','AbortError');
        const data=new Uint8Array(size);let at=0;for(const chunk of chunks){data.set(chunk,at);at+=chunk.byteLength;}chunks.length=0;
        const buffer=await decode(data.buffer);
        if(token!==generation||combined.aborted)throw new DOMException('Preparation cancelled','AbortError');
        const actual=decodedBytes(buffer);if(actual>maxTrackBytes||actual+bytes>maxBytes)throw Error('Decoded audio memory limit');
        entries.set(key,{buffer,bytes:actual});bytes+=actual;return buffer;
      }finally{controller.abort();await reader?.cancel().catch(()=>{});if(token===generation)pending=null;}
      });work=task.catch(()=>{});return task;
    }
  };
}
