import {radioPolicy,searchPlayerLibrary,listeningContext,listeningEntryPoints} from '../services/player-discovery.js';
import {reportPlexPlayback} from '../services/player-plex-reporting.js';
import {resolveRatedItem} from '../services/player-item-preferences.js';
import {relatedLibraryTracks,sonicLibraryTracks,uniqueRelatedSongs} from '../services/player-related.js';
import {savePlayerQueue} from '../services/player-queue-save.js';
import {playerRatingChoice,playerPreferences,rememberPlayerRating} from '../services/player-preferences.js';
import {createPlayerHistory} from '../services/player-history.js';
import {getPlayerSelection} from '../services/player-selection.js';
import {lyricStream,parseLyrics,readLyricText} from '../services/player-lyrics.js';
import {createPlexConversion,conversionTrack,ConversionError} from '../services/player-conversion.js';
import {Readable} from 'node:stream';
import {pipeline} from 'node:stream/promises';
import {getRoomTracks,getRoomPlaylists,validPartPath,validRange,audioMime} from '../services/listening-room.js';

export function registerPlayer(app,{db,requireUser,loadConfig,buildAppApiUrl,buildPlexAuthHeaders,getPreviewUserId}){
 const history=createPlayerHistory(db),convert=createPlexConversion();
 app.get('/api/player/entrypoints',requireUser,(req,res)=>{res.set('Cache-Control','no-store');res.json({items:listeningEntryPoints(db,String(getPreviewUserId?.(req)||req.session.user.username||''))});});
 app.get('/api/player/search',requireUser,(req,res)=>{res.set('Cache-Control','no-store');res.json(searchPlayerLibrary(db,String(getPreviewUserId?.(req)||req.session.user.username||''),req.query));});
 app.get('/api/player/context/:key',requireUser,(req,res)=>{res.set('Cache-Control','no-store');const value=listeningContext(db,String(getPreviewUserId?.(req)||req.session.user.username||''),String(req.params.key),loadConfig());if(!value)return res.sendStatus(404);res.json(value);});
 app.get('/listening-workspace',requireUser,(req,res)=>{res.set('Cache-Control','no-store');res.render('listening-workspace',{user:req.session.user,canSave:(loadConfig().mediaServer?.type||'plex')==='plex'&&req.session.user.source==='plex'&&!!req.session.plexServerToken&&!req.session.previewUserId});});
 app.get('/api/player/selection',requireUser,(req,res)=>{res.set('Cache-Control','no-store');try{res.json(getPlayerSelection(db,String(getPreviewUserId?.(req)||req.session.user.username||''),{kind:String(req.query.kind||''),key:String(req.query.key||'').slice(0,256),artist:String(req.query.artist||'').slice(0,300),album:String(req.query.album||'').slice(0,300)}));}catch(error){res.status(400).json({error:error.message});}});
 app.post('/api/player/listen',requireUser,async(req,res)=>{
  res.set('Cache-Control','no-store');const config=loadConfig(),user=req.session.user,body=req.body||{};
  if((config.mediaServer?.type||'plex')!=='plex'||user.source!=='plex'||!req.session.plexServerToken||req.session.previewUserId)return res.status(403).json({error:'Sign in as your own Plex listener to record playback.'});
  const {id,key,sequence,listenedMs,state}=body;
  if(!/^[a-f0-9]{32}$/.test(String(id||''))||!/^\d{1,20}$/.test(String(key||''))||!Number.isSafeInteger(sequence)||sequence<0||!Number.isFinite(listenedMs)||listenedMs<0||!['playing','paused','finished'].includes(state))return res.status(400).json({error:'Invalid listening report.'});
  try{
   let row=history.get(id);
   if(!row){
    if(listenedMs!==0)return res.status(409).json({error:'Start the listening session before reporting progress.'});
    const track=db.prepare('SELECT * FROM master_tracks WHERE rating_key=?').get(key);if(!track)return res.sendStatus(404);
    const response=await fetch(buildAppApiUrl(config.plex.url,'library/metadata/'+key),{headers:buildPlexAuthHeaders(req.session.plexServerToken,{Accept:'application/json'}),redirect:'error',signal:AbortSignal.timeout(15000)});
    if(!response.ok)return res.sendStatus(403);const metadata=(await response.json())?.MediaContainer?.Metadata?.[0];
    if(metadata?.type!=='track'||String(metadata.ratingKey)!==key||!(config.plex.libraries||[]).map(String).includes(String(metadata.librarySectionID)))return res.sendStatus(403);
    row=history.start({id,user:user.username,key,duration:Number(metadata.duration)||track.duration_ms});
   }
   if(row.user_id!==user.username||row.rating_key!==key)return res.sendStatus(404);
   const result=history.report({id,user:user.username,sequence,listenedMs,state,config});let plexReporting='disabled';if(!result.duplicate)try{plexReporting=await reportPlexPlayback({enabled:process.env.CURATORR_PLEX_TIMELINE==='1',config,session:req.session,id,key,position:body.positionMs,duration:row.duration_ms,state,buildAppApiUrl,buildPlexAuthHeaders});}catch{plexReporting='not-confirmed';}return res.json({...result,plexReporting});
  }catch{return res.status(502).json({error:'Listening history could not be saved.'});}
 });
 const preferenceListener=(req,res,next)=>{
  res.set('Cache-Control','no-store');
  if((loadConfig().mediaServer?.type||'plex')!=='plex'||req.session.user.source!=='plex'||!req.session.plexServerToken||req.session.previewUserId)return res.status(403).json({error:'Sign in as your own Plex listener to access your music.'});
  const key=String(req.params.key||'');
  if(!/^\d{1,20}$/.test(key)||!db.prepare('SELECT 1 FROM master_tracks WHERE rating_key=?').get(key))return res.status(404).json({error:'This track is not in the stored library.'});
  next();
 };
 async function ownRatedTrack(req) {
  const config=loadConfig(),key=req.params.key;
  const response=await fetch(buildAppApiUrl(config.plex.url,'library/metadata/'+key),{headers:buildPlexAuthHeaders(req.session.plexServerToken,{Accept:'application/json'}),redirect:'error',signal:AbortSignal.timeout(15000)});
  if(!response.ok)throw Error('Your Plex account could not read this track.');
  const track=(await response.json())?.MediaContainer?.Metadata?.[0];
  if(track?.type!=='track'||String(track.ratingKey)!==key||!(config.plex.libraries||[]).map(String).includes(String(track.librarySectionID)))throw Error('This track is outside your configured music libraries.');
  return track;
 }
 app.get('/api/player/lyrics/:key',requireUser,preferenceListener,async(req,res)=>{
  try{const track=await ownRatedTrack(req),stream=lyricStream(track);if(!stream)return res.json({available:false,timed:false,lines:[],message:'Plex has no supported lyrics for this track.'});const config=loadConfig(),response=await fetch(buildAppApiUrl(config.plex.url,stream.path.slice(1)),{headers:buildPlexAuthHeaders(req.session.plexServerToken,{Accept:'text/plain'}),redirect:'error',signal:AbortSignal.timeout(12000)});const lyrics=parseLyrics(await readLyricText(response));res.json({available:lyrics.lines.some(line=>line.text.trim()),provider:stream.provider,...lyrics});}catch{res.status(502).json({error:'Lyrics are unavailable from your Plex account.'});}
 });
 app.post('/api/player/convert/:key',requireUser,preferenceListener,async(req,res)=>{
  if(process.env.CURATORR_PLEX_CONVERSION!=='1')return res.status(409).json({error:'Plex conversion is not enabled on this instance.'});
  const controller=new AbortController(),close=()=>controller.abort();res.on('close',close);
  try{const track=await ownRatedTrack(req),config=loadConfig(),data=await convert({actor:req.session.user.username,base:config.plex.url,key:req.params.key,track,libraries:config.plex.libraries||[],headers:buildPlexAuthHeaders(req.session.plexServerToken),signal:controller.signal});if(!res.destroyed)res.set({'Content-Type':'audio/mpeg','X-Content-Type-Options':'nosniff','Cache-Control':'private, no-store'}).send(data);}
  catch(error){if(!res.destroyed)res.status(502).json({error:error instanceof ConversionError?error.message:error.message==='Preview blocks outbound provider requests'?'Conversion is blocked by this preview’s network policy. Original playback is still available.':'Plex conversion could not be prepared. This track may be unavailable, too long or over the memory limit. Your queue is kept.'});}
  finally{res.off('close',close);controller.abort();}
 });
 app.get('/api/player/info/:key',requireUser,preferenceListener,async(req,res)=>{
  try{const track=await ownRatedTrack(req),media=track.Media?.[0]||{},part=media.Part?.[0]||{},stream=(part.Stream||[]).find(s=>Number(s.streamType)===2)||{};
   const finite=value=>value!==null&&value!==undefined&&value!==''&&Number.isFinite(Number(value))?Number(value):null;
   let conversionAvailable=process.env.CURATORR_PLEX_CONVERSION==='1';try{conversionTrack(track,req.params.key,loadConfig().plex.libraries||[]);}catch{conversionAvailable=false;}
   res.json({loudness:{gain:finite(stream.gain),albumGain:finite(stream.albumGain),peak:finite(stream.peak),albumPeak:finite(stream.albumPeak)},codec:String(media.audioCodec||stream.codec||part.container||''),container:String(part.container||media.container||''),mime:audioMime(part,media)||'',bitrate:Number(media.bitrate)||0,sampleRate:Number(stream.samplingRate)||0,bitDepth:Number(stream.bitDepth)||0,channels:Number(media.audioChannels||stream.channels)||0,duration:Number(track.duration)||0,delivery:'direct',conversionAvailable,message:conversionAvailable?'Original Plex audio; optional explicit MP3 preparation for this track.':'Direct audio from Plex. Conversion is not enabled; browser format support varies.'});
  }catch{res.status(502).json({error:'Audio details could not be read from your Plex account.'});}
 });
 app.get('/api/player/preferences/:key',requireUser,preferenceListener,async(req,res)=>{
  try{const track=await ownRatedTrack(req);res.json(rememberPlayerRating(db,req.session.user.username,req.params.key,track.userRating||0));}
  catch{return res.status(502).json({error:'Your Plex rating could not be loaded. Try again.'});}
 });
 app.post('/api/player/preferences/:key',requireUser,preferenceListener,async(req,res)=>{
  const {rating,favourite}=req.body||{},change=Object.fromEntries(Object.entries({rating,favourite}).filter(([,value])=>value!==undefined));
  let stars;try{stars=playerRatingChoice(change);}catch{return res.status(400).json({error:'Choose a rating from 0 to 5 or a favourite state.'});}
  try{
   await ownRatedTrack(req);
   const config=loadConfig(),url=new URL(buildAppApiUrl(config.plex.url,':/rate'));
   url.searchParams.set('identifier','com.plexapp.plugins.library');url.searchParams.set('key',req.params.key);url.searchParams.set('rating',String(stars*2));
   const response=await fetch(url,{method:'PUT',headers:buildPlexAuthHeaders(req.session.plexServerToken,{Accept:'application/json'}),redirect:'error',signal:AbortSignal.timeout(15000)});
   if(!response.ok)throw Error('Rating was not accepted.');
   const confirmed=await ownRatedTrack(req);
   if(Number(confirmed.userRating||0)!==stars*2)throw Error('Rating was not confirmed.');
   res.json(rememberPlayerRating(db,req.session.user.username,req.params.key,stars*2));
  }catch{return res.status(502).json({error:'Plex could not confirm your rating. Try again.'});}
 });
 const ownItemAccount=(req,res,next)=>{res.set('Cache-Control','no-store');if((loadConfig().mediaServer?.type||'plex')!=='plex'||req.session.user.source!=='plex'||!req.session.plexServerToken||getPreviewUserId?.(req)||req.session.previewUserId)return res.status(403).json({error:'Sign in as your own Plex listener to rate music.'});next();};
 async function ownItem(req,selection){const config=loadConfig();return resolveRatedItem(db,config,selection,async key=>{const response=await fetch(buildAppApiUrl(config.plex.url,'library/metadata/'+key),{headers:buildPlexAuthHeaders(req.session.plexServerToken,{Accept:'application/json'}),redirect:'error',signal:AbortSignal.timeout(15000)});if(!response.ok)throw Error('Your Plex rating could not be read.');return (await response.json())?.MediaContainer?.Metadata?.[0];});}
 const itemRatingResult=(req,selection,item)=>selection.kind==='track'?rememberPlayerRating(db,req.session.user.username,String(item.ratingKey),item.userRating||0):playerPreferences(item.userRating||0);
 app.get('/api/player/item-preferences',requireUser,ownItemAccount,async(req,res)=>{try{const item=await ownItem(req,req.query);res.json(itemRatingResult(req,req.query,item));}catch(error){res.status(502).json({error:error.message||'Your rating could not be loaded.'});}});
 app.post('/api/player/item-preferences',requireUser,ownItemAccount,async(req,res)=>{const selection=req.body?.selection,{rating,favourite}=req.body||{},change=Object.fromEntries(Object.entries({rating,favourite}).filter(([,value])=>value!==undefined));let stars;try{stars=playerRatingChoice(change);}catch{return res.status(400).json({error:'Choose a rating from 0 to 5 or a favourite state.'});}try{const item=await ownItem(req,selection),config=loadConfig(),url=new URL(buildAppApiUrl(config.plex.url,':/rate'));url.searchParams.set('identifier','com.plexapp.plugins.library');url.searchParams.set('key',String(item.ratingKey));url.searchParams.set('rating',String(stars*2));const response=await fetch(url,{method:'PUT',headers:buildPlexAuthHeaders(req.session.plexServerToken,{Accept:'application/json'}),redirect:'error',signal:AbortSignal.timeout(15000)});if(!response.ok)throw Error('Plex did not accept the rating.');const confirmed=await ownItem(req,selection);if(String(confirmed.ratingKey)!==String(item.ratingKey)||Number(confirmed.userRating||0)!==stars*2)throw Error('Plex could not confirm your rating.');res.json(itemRatingResult(req,selection,confirmed));}catch(error){res.status(502).json({error:error.message||'Your rating could not be saved.'});}});
 app.get('/api/player/related/:key',requireUser,async(req,res)=>{
  res.set('Cache-Control','no-store');const key=String(req.params.key||''),seed=/^\d{1,20}$/.test(key)?db.prepare('SELECT * FROM master_tracks WHERE rating_key=?').get(key):null;
  if(!seed)return res.status(404).json({error:'This track is not in the stored library.'});
  const config=loadConfig(),allowed=(config.plex?.libraries||[]).map(String),user=String(getPreviewUserId?.(req)||req.session.user.username||'');
  const fallback=()=>relatedLibraryTracks(db,user,seed,allowed);
  function respond(data){if(req.query.radio!=='1')return res.json(data);const keys=String(req.query.history||'').split(',').filter(k=>/^\d{1,20}$/.test(k)).slice(-200),history=keys.map(k=>db.prepare('SELECT rating_key key,track_title title,artist_name artist FROM master_tracks WHERE rating_key=?').get(k)).filter(Boolean);const tracks=radioPolicy([...(data.sonic||[]),...(data.related||[])],history,{balance:req.query.balance,mode:req.query.mode,cooldown:req.query.cooldown});return res.json({...data,tracks,message:tracks.length?data.message+' Queue radio respects recent songs and artist cooldowns.':'No fresh matches fit these controls. Your queue is kept; try a shorter artist cooldown.'});}
  if((config.mediaServer?.type||'plex')!=='plex'||req.session.user.source!=='plex'||!req.session.plexServerToken||req.session.previewUserId)return respond({sonic:[],related:fallback(),basis:'metadata',message:'Suggestions use stored artists and genres. Sign in with Plex to check sonic matches.'});
  try{
   await ownRatedTrack(req);
   let sonic=[];try{
    const url=new URL(buildAppApiUrl(config.plex.url,'library/metadata/'+key+'/nearest'));url.searchParams.set('limit','32');url.searchParams.set('maxDistance','0.25');
    const response=await fetch(url,{headers:buildPlexAuthHeaders(req.session.plexServerToken,{Accept:'application/json'}),redirect:'error',signal:AbortSignal.timeout(8000)});
    if(response.ok)sonic=sonicLibraryTracks(db,user,seed,(await response.json())?.MediaContainer?.Metadata,allowed);
   }catch{}
   respond({sonic,related:uniqueRelatedSongs(fallback(),sonic),basis:sonic.length?'sonic':'metadata',message:sonic.length?'Sonic matches from Plex audio analysis.':'Plex sonic matches are unavailable for this track or account. Suggestions below use stored artists and genres.'});
  }catch{return res.status(403).json({error:'Your Plex account could not read this track.'});}
 });
 app.post('/api/player/queue/save',requireUser,(req,res)=>{
  res.set('Cache-Control','no-store');if((loadConfig().mediaServer?.type||'plex')!=='plex'||req.session.user.source!=='plex'||!req.session.plexServerToken||req.session.previewUserId)return res.status(403).json({error:'Sign in as your own Plex listener to save your queue.'});
  try{res.json(savePlayerQueue(db,req.session.user.username,req.body||{},(loadConfig().plex?.libraries||[]).map(String)));}catch(error){res.status(error instanceof TypeError?400:500).json({error:error instanceof TypeError?error.message:'Your queue could not be saved.'});}
 });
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
