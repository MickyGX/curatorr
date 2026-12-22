import {getRoomTracks} from './listening-room.js';
import {resolveUserSmartConfig} from '../db.js';
import {relatedSongKey} from './player-related.js';
const artistKey=value=>String(value||'').trim().toLocaleLowerCase();
export function radioPolicy(candidates,history=[],{balance='balanced',mode='related',cooldown=3}={}){
 const recent=history.slice(-200),songs=new Set(recent.map(relatedSongKey)),artists=new Set(recent.slice(-Math.min(10,Math.max(0,Number(cooldown)||0))).map(t=>artistKey(t.artist))),seen=new Set();
 const usable=candidates.filter(t=>{const key=relatedSongKey(t);if(songs.has(key)||seen.has(key)||artists.has(artistKey(t.artist)))return false;seen.add(key);return true;});
 const score=t=>balance==='familiar'?Math.log2(2+Number(t.plays||0)):balance==='discovery'?-Number(t.plays||0):0;
 const ranked=usable.map((t,i)=>({...t,policyScore:score(t)+(mode==='sonic'&&t.basis==='sonic'?100:0),order:i})).sort((a,b)=>b.policyScore-a.policyScore||a.order-b.order);
 const output=[];let last=artistKey(recent.at(-1)?.artist);while(ranked.length&&output.length<12){let at=ranked.findIndex(t=>artistKey(t.artist)!==last);if(at<0)break;const [track]=ranked.splice(at,1);last=artistKey(track.artist);const {policyScore,order,...clean}=track;output.push({...clean,reason:track.reason+' · '+(balance==='familiar'?'familiar listening':balance==='discovery'?'less heard by you':'balanced listening')+(mode==='sonic'?' · sonic matches first':'')});}
 return output;
}
export function searchPlayerLibrary(db,user,{q='',kind='tracks',page=1}={}){
 const query=String(q).trim().slice(0,120),size=20,number=Math.min(10000,Math.max(1,Math.floor(Number(page)||1))),offset=(number-1)*size;
 if(!query||!user)return {items:[],page:number,hasMore:false};const term='%'+query.replace(/[\\%_]/g,'\\$&')+'%';let items;
 if(kind==='artists')items=db.prepare("SELECT artist_name artist,COUNT(*) tracks,MIN(rating_key) key FROM master_tracks WHERE artist_name LIKE ? ESCAPE '\\' GROUP BY artist_name COLLATE NOCASE ORDER BY artist_name COLLATE NOCASE LIMIT ? OFFSET ?").all(term,size+1,offset);
 else if(kind==='albums')items=db.prepare("SELECT artist_name artist,album_name album,COUNT(*) tracks,MIN(rating_key) key FROM master_tracks WHERE album_name!='' AND (album_name LIKE ? ESCAPE '\\' OR artist_name LIKE ? ESCAPE '\\') GROUP BY artist_name COLLATE NOCASE,album_name COLLATE NOCASE ORDER BY album_name COLLATE NOCASE,artist_name COLLATE NOCASE LIMIT ? OFFSET ?").all(term,term,size+1,offset);
 else if(kind==='playlists')items=db.prepare("SELECT playlist_key key,playlist_title title,audience,track_count tracks FROM user_generated_playlists WHERE user_plex_id=? AND playlist_title LIKE ? ESCAPE '\\' ORDER BY playlist_title COLLATE NOCASE,playlist_key LIMIT ? OFFSET ?").all(user,term,size+1,offset);
 else items=db.prepare("SELECT m.rating_key key,m.track_title title,m.artist_name artist,m.album_name album,m.duration_ms duration,COALESCE(s.play_count,0) plays,COALESCE(s.skip_count,0) skips FROM master_tracks m LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=? WHERE m.track_title LIKE ? ESCAPE '\\' OR m.artist_name LIKE ? ESCAPE '\\' OR m.album_name LIKE ? ESCAPE '\\' ORDER BY m.track_title COLLATE NOCASE,m.rating_key LIMIT ? OFFSET ?").all(user,term,term,term,size+1,offset);
 return {kind,items:items.slice(0,size),page:number,hasMore:items.length>size};
}
export function listeningContext(db,user,key,config){
 const track=db.prepare('SELECT rating_key key,track_title title,artist_name artist,duration_ms duration FROM master_tracks WHERE rating_key=?').get(key);if(!track)return null;
 const stats=db.prepare('SELECT * FROM track_stats WHERE user_plex_id=? AND plex_rating_key=?').get(user,key)||{},artist=db.prepare('SELECT * FROM artist_stats WHERE user_plex_id=? AND artist_name=? COLLATE NOCASE').get(user,track.artist)||{},smart=resolveUserSmartConfig(db,config,user);
 return {tier:stats.tier||'curatorr',plays:stats.play_count||0,skips:stats.skip_count||0,streak:stats.consecutive_skips||0,preference:stats.manually_included?'Pinned':stats.manually_excluded?'Excluded':'Neither',eligible:!!stats.manually_included||!stats.manually_excluded&&!stats.excluded_from_smart&&(!!artist.manually_included||!artist.manually_excluded&&!artist.excluded_from_smart),skipSeconds:Number(smart.skipThresholdSeconds)||30,completionSeconds:Number(smart.completionThresholdSeconds)||30,skipLimit:Number(smart.songSkipLimit)||3,message:'Curatorr tiers reflect listening time and curation rules. Plex stars and favourites are separate. Saved playlists keep the selection from their last build; playback does not regenerate them.'};
}

export function listeningEntryPoints(db,user,now=Date.now()){
 if(!user)return [];const cutoff=now-90*24*60*60*1000,counts=db.prepare('SELECT SUM(CASE WHEN COALESCE(s.last_played_at,0)>0 THEN 1 ELSE 0 END) recent,SUM(CASE WHEN COALESCE(s.play_count,0)>0 THEN 1 ELSE 0 END) favourites,SUM(CASE WHEN COALESCE(s.play_count,0)>0 AND COALESCE(s.last_played_at,0)<? THEN 1 ELSE 0 END) rediscover,SUM(CASE WHEN COALESCE(s.play_count,0)=0 THEN 1 ELSE 0 END) unheard FROM master_tracks m LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=?').get(cutoff,user);
 return ['recent','favourites','rediscover','unheard'].map(source=>({source,count:Number(counts[source]||0),artKey:getRoomTracks(db,user,{source,limit:1})[0]?.key||''}));
}
