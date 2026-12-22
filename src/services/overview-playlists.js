import {getPlaylistInsights} from './playlist-insights.js';
export function getPopularPlaylists(db,owner,listener){
 if(!owner||!listener)return [];
 return db.prepare(`SELECT g.playlist_key key,g.playlist_title title,g.track_count tracks,g.last_synced_at synced,
 COALESCE(SUM(s.play_count),0) trackPlays,SUM(CASE WHEN s.play_count>0 THEN 1 ELSE 0 END) heardTracks
 FROM user_generated_playlists g LEFT JOIN playlist_tracks p ON p.user_plex_id=g.user_plex_id AND p.playlist_key=g.playlist_key
 LEFT JOIN track_stats s ON s.plex_rating_key=p.rating_key AND s.user_plex_id=?
 WHERE g.user_plex_id=? AND g.active=1 GROUP BY g.id HAVING trackPlays>0
 ORDER BY trackPlays DESC,heardTracks DESC,g.playlist_title COLLATE NOCASE,g.playlist_key LIMIT 4`).all(listener,owner);
}
export function getOverviewPlaylist(db,owner,key,listener,page=1){
 const playlist=db.prepare('SELECT playlist_key key,playlist_title title,track_count tracks,missing_count missing,last_synced_at synced FROM user_generated_playlists WHERE user_plex_id=? AND playlist_key=?').get(owner,key);
 if(!playlist)return null;
 const total=db.prepare('SELECT COUNT(*) n FROM playlist_tracks WHERE user_plex_id=? AND playlist_key=?').get(owner,key).n;
 page=Math.max(1,Math.min(Math.max(1,Math.ceil(total/100)),parseInt(page)||1));
 const tracks=db.prepare(`SELECT p.rating_key key,COALESCE(m.track_title,'Unknown track') title,
 COALESCE(NULLIF(p.artist_name,''),m.artist_name,'Unknown artist') artist,COALESCE(m.album_name,'') album,COALESCE(m.duration_ms,0) duration
 FROM playlist_tracks p LEFT JOIN master_tracks m ON m.rating_key=p.rating_key WHERE p.user_plex_id=? AND p.playlist_key=? ORDER BY p.source_position,p.rating_key LIMIT 100 OFFSET ?`).all(owner,key,(page-1)*100);
 return {playlist,tracks,total,page,nextPage:page*100<total?page+1:null,insights:getPlaylistInsights(db,owner,key,listener)};
}
