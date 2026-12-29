import {uniqueRelatedSongs} from './player-related.js';
export function getDrawerTracks(db,artist,album='',offset=0,userId='',sort='personal'){
 sort=sort==='popularity'?'popularity':'personal';
 offset=Number(offset);offset=Number.isSafeInteger(offset)&&offset>0?offset:0;
 const candidates=db.prepare(`SELECT m.rating_key key,m.artist_name artist,m.track_title title,m.album_name album,m.duration_ms duration,COALESCE(s.play_count,0) plays,COALESCE(m.rating_count,0) popularity FROM master_tracks m LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=? WHERE m.artist_name=? COLLATE NOCASE AND m.rating_key IS NOT NULL AND m.rating_key!='' ${album?'AND m.album_name=? COLLATE NOCASE':''} ORDER BY ${album?'':sort==='popularity'?'COALESCE(m.rating_count,0) DESC,':'COALESCE(s.play_count,0) DESC,'}m.album_name COLLATE NOCASE,m.file_path,m.rating_key ${album?'LIMIT 51 OFFSET ?':''}`).all(userId||'',artist,...(album?[album,offset]:[]));
 const rows=album?candidates:uniqueRelatedSongs(candidates).slice(offset,offset+51);
 const trackList=rows.slice(0,50).map((t,i)=>({key:t.key,title:t.title,index:offset+i+1,thumb:'/api/music/thumb/track/'+encodeURIComponent(t.key),meta:[!album?(sort==='popularity'?(t.popularity?Number(t.popularity).toLocaleString()+' Plex ratings':'Plex popularity unavailable'):Number(t.plays).toLocaleString()+' plays'):'',t.album,t.duration?Math.floor(t.duration/60000)+':'+String(Math.floor(t.duration/1000)%60).padStart(2,'0'):''].filter(Boolean).join(' · ')}));
 const trackMore=rows.length>50?'/api/music/overview/tracks?'+new URLSearchParams({artist,album,sort,offset:String(offset+50),...(userId?{user:userId}:{})}):'';
 return {trackList,trackMore};
}
