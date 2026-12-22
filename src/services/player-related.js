const parse=value=>{try{return JSON.parse(value||'[]').map(s=>String(s).toLowerCase().trim());}catch{return [];}};
export function relatedLibraryTracks(db,user,seed,allowed=[],limit=24) {
 const tags=new Set(parse(seed.genres));
 return db.prepare(`SELECT m.rating_key key,m.track_title title,m.artist_name artist,m.album_name album,m.duration_ms duration,m.library_key library,m.genres,COALESCE(s.play_count,0) plays,COALESCE(s.skip_count,0) skips,
 COALESCE(s.manually_included,0) included,COALESCE(s.manually_excluded,0) excluded,COALESCE(s.excluded_from_smart,0) autoExcluded,
 COALESCE(a.manually_excluded,0) artistExcluded,COALESCE(a.excluded_from_smart,0) artistAutoExcluded,COALESCE(a.manually_included,0) artistIncluded
 FROM master_tracks m LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=? LEFT JOIN artist_stats a ON a.artist_name=m.artist_name AND a.user_plex_id=?
 WHERE m.rating_key!=? ORDER BY (m.artist_name=? COLLATE NOCASE) DESC,COALESCE(s.play_count,0),m.rating_key LIMIT 4000`).all(user,user,seed.rating_key,seed.artist_name).filter(t=>
  (!t.library||!allowed.length||allowed.includes(String(t.library)))&&(t.included||!t.excluded&&!t.autoExcluded&&(t.artistIncluded||!t.artistExcluded&&!t.artistAutoExcluded))
 ).map(t=>{const shared=parse(t.genres).filter(g=>tags.has(g)),same=t.artist.toLowerCase()===String(seed.artist_name).toLowerCase();return {...t,score:(same?2:0)+shared.length,reason:same?'More from '+seed.artist_name:shared.length?'Shared library genre: '+shared.slice(0,2).join(', '):''};})
 .filter(t=>t.score>0).sort((a,b)=>b.score-a.score||a.plays-b.plays||a.key.localeCompare(b.key)).slice(0,limit).map(({key,title,artist,album,duration,plays,skips,reason})=>({key,title,artist,album,duration,plays,skips,reason,basis:'metadata'}));
}
export function sonicLibraryTracks(db,user,seed,items,allowed=[],limit=24) {
 const seen=new Set([String(seed.rating_key)]),tracks=[];
 const row=db.prepare(`SELECT m.rating_key key,m.track_title title,m.artist_name artist,m.album_name album,m.duration_ms duration,m.library_key library,COALESCE(s.play_count,0) plays,COALESCE(s.skip_count,0) skips,
 COALESCE(s.manually_included,0) included,COALESCE(s.manually_excluded,0) excluded,COALESCE(s.excluded_from_smart,0) autoExcluded,
 COALESCE(a.manually_excluded,0) artistExcluded,COALESCE(a.excluded_from_smart,0) artistAutoExcluded,COALESCE(a.manually_included,0) artistIncluded
 FROM master_tracks m LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=? LEFT JOIN artist_stats a ON a.artist_name=m.artist_name AND a.user_plex_id=? WHERE m.rating_key=?`);
 for(const item of Array.isArray(items)?items:[]){const key=String(item.ratingKey||'');if(item.type!=='track'||seen.has(key)||!/^\d{1,20}$/.test(key))continue;seen.add(key);const t=row.get(user,user,key);if(!t)continue;const section=String(item.librarySectionID||t.library||'');if(!section||!allowed.includes(section)||t.library&&!allowed.includes(String(t.library)))continue;if(!t.included&&(t.excluded||t.autoExcluded||!t.artistIncluded&&(t.artistExcluded||t.artistAutoExcluded)))continue;
  tracks.push({key:t.key,title:t.title,artist:t.artist,album:t.album,duration:t.duration,plays:t.plays,skips:t.skips,basis:'sonic',reason:'Plex sonic match for '+seed.track_title});if(tracks.length===limit)break;
 }
 return tracks;
}
