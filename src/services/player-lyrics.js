export function lyricStream(track){
 for(const media of track?.Media||[])for(const part of media.Part||[])for(const stream of part.Stream||[])if(Number(stream.streamType)===4&&/^\/library\/streams\/\d{1,20}$/.test(String(stream.key||''))&&['lrc','txt','text',''].includes(String(stream.format||stream.codec||'').toLowerCase()))return {path:stream.key,provider:String(stream.providerTitle||stream.provider||'Plex').slice(0,160)};
 return null;
}
export function parseLyrics(text){
 if(typeof text!=='string'||Buffer.byteLength(text)>128*1024)throw new TypeError('Lyrics are too large.');
 text=text.replace(/^\uFEFF/,'').replace(/\r\n?/g,'\n');const raw=text.split('\n');if(raw.length>2000)throw new TypeError('Too many lyric lines.');
 const offsetTag=text.match(/^\[offset:([+-]?\d{1,6})\]$/m),offset=Math.max(-60000,Math.min(60000,Number(offsetTag?.[1])||0))/1000;
 const timed=[],plain=[];for(const line of raw){const tags=[...line.matchAll(/\[(\d{1,3}):([0-5]\d)(?:[.:](\d{1,3}))?\]/g)],content=line.replace(/^(?:\[\d{1,3}:[0-5]\d(?:[.:]\d{1,3})?\])+/,'').slice(0,2000);if(tags.length){for(const tag of tags){if(timed.length>=4000)throw new TypeError('Too many timed lyric lines.');timed.push({time:Math.max(0,Number(tag[1])*60+Number(tag[2])+Number('0.'+(tag[3]||'0'))+offset),text:content});}}else if(!/^\[(?:ar|al|ti|au|by|offset|re|ve|length):/i.test(line))plain.push({time:null,text:line.slice(0,2000)});}
 return timed.length?{timed:true,lines:timed.sort((a,b)=>a.time-b.time)}:{timed:false,lines:plain};
}
export async function readLyricText(response){
 if(!response.ok||!response.body)throw Error('Lyrics could not be read.');
 const mime=(response.headers.get('content-type')||'').split(';')[0].toLowerCase();if(!['text/plain','text/x-lrc','application/x-lrc','application/octet-stream',''].includes(mime))throw Error('Unsupported lyric format.');
 if(Number(response.headers.get('content-length'))>128*1024)throw Error('Lyrics are too large.');
 const reader=response.body.getReader(),parts=[];let size=0;try{for(;;){const item=await reader.read();if(item.done)break;size+=item.value.byteLength;if(size>128*1024)throw Error('Lyrics are too large.');parts.push(item.value);}return new TextDecoder('utf-8',{fatal:true}).decode(Buffer.concat(parts));}finally{await reader.cancel().catch(()=>{});}
}
