// Read-only queue data. Playback never regenerates or synchronises a playlist.
export function getRoomTracks(db, listener, {query='', source='recent', playlist='', limit=50,offset=0,key='',maxLimit=100}={}) {
 const size=Math.min(Math.max(1,Math.min(50001,Number(maxLimit)||100)),Math.max(1,Number(limit)||50)),text=String(query).trim().slice(0,120);
 if(!listener)return [];
 const params=[listener],where=[];
 let joins='LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=?',order='COALESCE(s.last_played_at,0) DESC,m.rating_key';
 if(playlist){joins+=' JOIN playlist_tracks p ON p.rating_key=m.rating_key AND p.user_plex_id=? AND p.playlist_key=?';params.push(listener,String(playlist).slice(0,256));order='p.source_position,m.rating_key';}
 else if(source==='unheard')where.push('COALESCE(s.play_count,0)=0');
 else if(source==='rediscover'){where.push('COALESCE(s.play_count,0)>0 AND COALESCE(s.last_played_at,0)<?');params.push(Date.now()-90*24*60*60*1000);order='s.last_played_at,m.rating_key';}
 else if(source==='favourites'){where.push('COALESCE(s.play_count,0)>0');order='s.play_count DESC,m.rating_key';}
 else if(source==='shuffle')order='RANDOM()';
 else if(source==='recent')where.push('COALESCE(s.last_played_at,0)>0');
 if(key){where.push('m.rating_key=?');params.push(String(key));}
 if(text){where.push("(m.track_title LIKE ? ESCAPE '\\' OR m.artist_name LIKE ? ESCAPE '\\' OR m.album_name LIKE ? ESCAPE '\\')");const term='%'+text.replace(/[\\%_]/g,'\\$&')+'%';params.push(term,term,term);}
 return db.prepare(`SELECT m.rating_key key,m.track_title title,m.artist_name artist,m.album_name album,m.duration_ms duration,COALESCE(s.play_count,0) plays,COALESCE(s.skip_count,0) skips FROM master_tracks m ${joins} ${where.length?'WHERE '+where.join(' AND '):''} ORDER BY ${order} LIMIT ? OFFSET ?`).all(...params,size,Math.min(1000000,Math.max(0,Math.floor(Number(offset)||0))));
}
export function getRoomPlaylists(db,listener){if(!listener)return [];return db.prepare('SELECT playlist_key key,playlist_title title,audience,playlist_type type,track_count tracks FROM user_generated_playlists WHERE user_plex_id=? AND (active=1 OR backup_only=1) ORDER BY playlist_title LIMIT 100').all(listener);}
export function validPartPath(value){return typeof value==='string'&&/^\/library\/parts\/\d+\/\d+\/file\.[A-Za-z0-9]{1,8}$/.test(value);}
export function validRange(value){return !value||/^bytes=\d*-\d*$/.test(value)&&value!=='bytes=-';}
export function audioMime(part,media){const ext=String(part.container||media.container||part.key?.split('.').pop()||'').toLowerCase();return ({mp3:'audio/mpeg',flac:'audio/flac',m4a:'audio/mp4',mp4:'audio/mp4',aac:'audio/aac',ogg:'audio/ogg',opus:'audio/ogg',wav:'audio/wav',alac:'audio/mp4'})[ext]||null;}
