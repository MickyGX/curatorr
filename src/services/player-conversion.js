import {randomUUID} from 'node:crypto';

export class ConversionError extends Error {}
export const CONVERSION_LIMIT=32*1024*1024;
export function conversionTrack(track,key,libraries){
 if(!/^\d{1,20}$/.test(key)||track?.type!=='track'||String(track.ratingKey)!==key||!libraries.map(String).includes(String(track.librarySectionID)))throw Error('Track is outside your music libraries.');
 if(!Number.isFinite(Number(track.duration))||Number(track.duration)<=0||Number(track.duration)>15*60*1000)throw Error('Conversion supports tracks up to 15 minutes.');
 if(!track.Media?.[0]?.Part?.[0]||track.Media[0].Part.length!==1)throw Error('Conversion requires a single audio part.');
 return track;
}

// One explicit, bounded complete-track preparation. No shared cache or provider token in URLs.
export function createPlexConversion({fetch:request=globalThis.fetch,id=randomUUID,limit=CONVERSION_LIMIT}={}){
 const active=new Set();
 return async function convert({actor,base,key,track,libraries,headers,signal}){
  conversionTrack(track,key,libraries);
  if(active.has(actor)||active.size>=2)throw Error('A conversion is already preparing. Wait for it to finish.');
  const session=id(),controller=new AbortController(),combined=AbortSignal.any([controller.signal,AbortSignal.timeout(90000),...(signal?[signal]:[])]);
  const normalized=String(base||'').trim().replace(/\/+$/,'');const baseUrl=new URL((/^https?:\/\//i.test(normalized)?normalized:'http://'+normalized)+'/');if(!['http:','https:'].includes(baseUrl.protocol)||baseUrl.username||baseUrl.password||baseUrl.search||baseUrl.hash)throw new ConversionError('The Plex conversion URL is not supported.');
  const url=new URL('music/:/transcode/universal/start.mp3',baseUrl);
  for(const [name,value]of Object.entries({path:'/library/metadata/'+key,mediaIndex:0,partIndex:0,protocol:'http',directPlay:0,directStream:0,directStreamAudio:0,audioCodec:'mp3',musicBitrate:192,maxAudioBitrate:192,offset:0,session}))url.searchParams.set(name,String(value));
  active.add(actor);let reader;
  try{
   const response=await request(url,{headers:{...headers,Accept:'audio/mpeg','Accept-Encoding':'identity','X-Plex-Client-Identifier':'curatorr-conversion-'+session,'X-Plex-Client-Profile-Extra':'add-transcode-target(type=musicProfile&context=streaming&protocol=http&container=mp3&audioCodec=mp3)'},redirect:'error',signal:combined});
   if(!response.ok)throw new ConversionError('Plex declined MP3 preparation (HTTP '+response.status+'). Original playback is still available.');if(!response.body)throw new ConversionError('Plex returned no converted audio.');
   const mime=(response.headers.get('content-type')||'').split(';')[0].trim();
   if(!['audio/mpeg','audio/mp3','application/octet-stream'].includes(mime)||Number(response.headers.get('content-length'))>limit)throw new ConversionError('Converted audio exceeds the supported format or memory limit.');
   reader=response.body.getReader();const chunks=[];let size=0;
   for(;;){const {done,value}=await reader.read();if(done)break;size+=value.byteLength;if(size>limit)throw Error('Converted audio exceeds the 32 MB preparation limit.');chunks.push(value);}
   const data=Buffer.concat(chunks),mp3=data.subarray(0,3).toString()==='ID3'||(data.length>=4&&data[0]===255&&(data[1]&224)===224&&(data[1]&6)===2);
   if(!mp3)throw new ConversionError('Plex did not return supported MP3 audio.');
   return data;
  }finally{
   controller.abort();await reader?.cancel().catch(()=>{});
   // Stop only the session UUID created by this request, even after disconnect or failure.
   const stop=new URL('music/:/transcode/universal/stop',baseUrl);stop.searchParams.set('session',session);
   try{await request(stop,{headers:{...headers,'X-Plex-Client-Identifier':'curatorr-conversion-'+session},redirect:'error',signal:AbortSignal.timeout(5000)});}catch{}
   active.delete(actor);
  }
 };
}
