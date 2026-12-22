import {Readable} from 'node:stream';
import {pipeline} from 'node:stream/promises';
import {getRoomTracks,getRoomPlaylists,validPartPath,validRange,audioMime} from '../services/listening-room.js';

export function registerPlayer(app,{db,requireUser,loadConfig,buildAppApiUrl,buildPlexAuthHeaders,getPreviewUserId}){
 const listener=req=>String(getPreviewUserId?.(req)||req.session?.user?.username||'').trim();
 app.get('/api/player/queue',requireUser,(req,res)=>{
  res.set('Cache-Control','no-store');
  const config=loadConfig(),playback=(config.mediaServer?.type||'plex')!=='plex'?'unsupported':req.session.user.source==='plex'&&req.session.plexServerToken&&!req.session.previewUserId?'ready':'sign-in';
  const tracks=getRoomTracks(db,listener(req),{query:req.query.q,source:req.query.key?'all':req.query.source,playlist:req.query.playlist,offset:req.query.offset,key:req.query.key});
  res.json({tracks,hasMore:tracks.length===50&&req.query.source!=='shuffle'&&!req.query.key,playlists:getRoomPlaylists(db,listener(req)),listener:listener(req),playback});
 });
 app.get('/api/player/stream/:key',requireUser,async(req,res)=>{
  res.set({'Cache-Control':'private, no-store','X-Content-Type-Options':'nosniff'});
  const config=loadConfig(),user=req.session.user;
  // A local administrator or preview identity must never borrow the server owner's token.
  if((config.mediaServer?.type||'plex')!=='plex')return res.status(409).json({error:'Browser playback currently supports Plex. Other music sources are coming next.'});
  if(user.source!=='plex'||!req.session.plexServerToken)return res.status(403).json({error:'Sign in with your Plex music account to play your library.'});
  if(req.session.previewUserId)return res.status(403).json({error:'Leave listener preview mode before starting playback.'});
  const key=String(req.params.key||'');
  if(!/^\d{1,20}$/.test(key)||!db.prepare('SELECT 1 FROM master_tracks WHERE rating_key=?').get(key))return res.status(404).json({error:'This track is not in the stored library.'});
  if(!validRange(req.headers.range))return res.status(416).end();
  const controller=new AbortController(),timer=setTimeout(()=>controller.abort(),30*60*1000);
  const close=()=>controller.abort();res.on('close',close);
  try{
   const headers=buildPlexAuthHeaders(req.session.plexServerToken,{Accept:'application/json'});
   const metadata=await fetch(buildAppApiUrl(config.plex.url,'library/metadata/'+key),{headers,signal:AbortSignal.any([controller.signal,AbortSignal.timeout(15000)]),redirect:'error'});
   if(!metadata.ok)return res.status(metadata.status===401||metadata.status===403?403:502).json({error:'Your Plex account could not read this track.'});
   const track=(await metadata.json())?.MediaContainer?.Metadata?.[0];
   const allowed=(config.plex.libraries||[]).map(String);
   if(track?.type!=='track'||String(track.ratingKey)!==key||!allowed.includes(String(track.librarySectionID)))return res.status(403).json({error:'This track is outside the configured music libraries.'});
   const media=track.Media?.[0],part=media?.Part?.[0],mime=part&&audioMime(part,media);
   if(!part||!validPartPath(part.key)||!mime)return res.status(415).json({error:'This audio format is not available for direct browser playback.'});
   const audioHeaders=buildPlexAuthHeaders(req.session.plexServerToken,{Accept:'audio/*','Accept-Encoding':'identity'});if(req.headers.range)audioHeaders.Range=req.headers.range;
   const upstream=await fetch(buildAppApiUrl(config.plex.url,part.key.slice(1)),{headers:audioHeaders,signal:controller.signal,redirect:'error'});
   if(upstream.status===416){const range=upstream.headers.get('content-range');if(range)res.set('Content-Range',range);return res.status(416).end();}
   if(![200,206].includes(upstream.status)||!upstream.body)return res.status(502).json({error:'Plex could not start the audio stream.'});
   res.status(upstream.status).type(mime);for(const name of ['content-length','content-range','accept-ranges']){const value=upstream.headers.get(name);if(value)res.set(name,value);}
   await pipeline(Readable.fromWeb(upstream.body),res,{signal:controller.signal});
  }catch{if(!res.headersSent&&!res.destroyed)res.status(502).json({error:'Playback could not connect to Plex. Check the connection and try again.'});else if(!res.destroyed)res.destroy();}
  finally{clearTimeout(timer);res.off('close',close);controller.abort();}
 });
}
