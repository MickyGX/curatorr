export function getDrawerTracks(db,artist,album='',offset=0){
 offset=Number(offset);offset=Number.isSafeInteger(offset)&&offset>0?offset:0;
 const rows=db.prepare(`SELECT rating_key key,track_title title,album_name album,duration_ms duration FROM master_tracks WHERE artist_name=? COLLATE NOCASE AND rating_key IS NOT NULL AND rating_key!='' ${album?'AND album_name=? COLLATE NOCASE':''} ORDER BY album_name COLLATE NOCASE,file_path,rating_key LIMIT 51 OFFSET ?`).all(artist,...(album?[album]:[]),offset);
 const trackList=rows.slice(0,50).map((t,i)=>({key:t.key,title:t.title,index:offset+i+1,thumb:'/api/music/thumb/track/'+encodeURIComponent(t.key),meta:[t.album,t.duration?Math.floor(t.duration/60000)+':'+String(Math.floor(t.duration/1000)%60).padStart(2,'0'):''].filter(Boolean).join(' · ')}));
 const trackMore=rows.length>50?'/api/music/overview/tracks?'+new URLSearchParams({artist,album,offset:String(offset+50)}):'';
 return {trackList,trackMore};
}
