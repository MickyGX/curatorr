const STATUS="CASE WHEN COALESCE(s.excluded_from_smart,0)=1 THEN 'skip' WHEN s.tier IN ('belter','decent','half-decent','skip') THEN s.tier WHEN COALESCE(s.skip_count,0)>0 THEN 'half-decent' WHEN COALESCE(s.play_count,0)>0 THEN 'decent' ELSE 'curatorr' END";
const ORDERS={plays:'COALESCE(s.play_count,0)',track:'m.track_title COLLATE NOCASE',artist:'m.artist_name COLLATE NOCASE',album:'m.album_name COLLATE NOCASE',skips:'COALESCE(s.skip_count,0)',recent:'s.last_played_at',bpm:'e.bpm',status:`CASE (${STATUS}) WHEN 'belter' THEN 5 WHEN 'curatorr' THEN 4 WHEN 'decent' THEN 3 WHEN 'half-decent' THEN 2 ELSE 1 END`};
export function getLibraryPage(db,userId,query={},favourites=[]){
 const q=String(query.q||'').trim().slice(0,150),scope=['library','heard','unplayed','favourites'].includes(query.scope)?query.scope:'library',sort=Object.hasOwn(ORDERS,query.sort)?query.sort:'plays';
 const direction=['asc','desc'].includes(query.direction)?query.direction:['track','artist','album'].includes(sort)?'asc':'desc';
 const tier=['belter','decent','half-decent','skip','curatorr'].includes(query.tier)?query.tier:'all';
 userId=userId||''; const params=[userId],where=[];
 if(tier!=='all'){where.push('('+STATUS+')=?');params.push(tier);}
 if(q){where.push("(m.track_title LIKE ? ESCAPE '\\' OR m.artist_name LIKE ? ESCAPE '\\' OR m.album_name LIKE ? ESCAPE '\\')");const term='%'+q.replace(/[\\%_]/g,'\\$&')+'%';params.push(term,term,term);}
 if(scope==='favourites'){where.push('m.rating_key IN (SELECT value FROM json_each(?))');params.push(JSON.stringify(favourites.map(i=>i.key)));}
 if(scope==='heard'||scope==='unplayed'){where.push((scope==='unplayed'?'NOT ':'')+'EXISTS(SELECT 1 FROM play_events p WHERE p.user_plex_id=? AND p.plex_rating_key=m.rating_key)');params.push(userId);}
 const clause=' FROM master_tracks m LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=? LEFT JOIN track_enrichment e ON e.rating_key=m.rating_key'+(where.length?' WHERE '+where.join(' AND '):'');
 const total=db.prepare('SELECT COUNT(*) n'+clause).get(...params).n,pages=Math.max(1,Math.ceil(total/20)),page=Math.max(1,Math.min(pages,parseInt(query.page)||1));
 const rows=db.prepare('SELECT m.rating_key,m.track_title,m.artist_name,m.album_name,m.rating_count,COALESCE(s.play_count,0) total_plays,COALESCE(s.skip_count,0) total_skips,COALESCE(s.consecutive_skips,0) skip_streak,COALESCE(s.excluded_from_smart,0) excluded,COALESCE(s.manually_excluded,0) manually_excluded,COALESCE(s.manually_included,0) force_included,s.tier,s.last_played_at,e.bpm,e.camelot_key,e.energy,m.genres,m.moods,m.file_path,m.duration_ms,e.track_year,e.original_release_date,e.musical_key,e.danceability,e.loudness,e.loudness_range,e.peak,e.track_gain,e.album_gain,e.album_peak,e.album_range,e.analysis_source'+clause+' ORDER BY '+ORDERS[sort]+' '+direction+',m.track_title,m.rating_key LIMIT 20 OFFSET ?').all(...params,(page-1)*20);
 return {rows,total,pages,page,q,scope,sort,direction,tier};
}

export function getLibraryTrack(db,userId,key){
 return db.prepare('SELECT m.rating_key,m.track_title,m.artist_name,m.album_name,m.rating_count,COALESCE(s.play_count,0) total_plays,COALESCE(s.skip_count,0) total_skips,COALESCE(s.consecutive_skips,0) skip_streak,COALESCE(s.excluded_from_smart,0) excluded,COALESCE(s.manually_excluded,0) manually_excluded,COALESCE(s.manually_included,0) force_included,s.tier,s.last_played_at,e.bpm,e.camelot_key,e.energy,m.genres,m.moods,m.file_path,m.duration_ms,e.track_year,e.original_release_date,e.musical_key,e.danceability,e.loudness,e.loudness_range,e.peak,e.track_gain,e.album_gain,e.album_peak,e.album_range,e.analysis_source FROM master_tracks m LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=? LEFT JOIN track_enrichment e ON e.rating_key=m.rating_key WHERE m.rating_key=?').get(userId||'',String(key));
}
