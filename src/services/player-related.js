// Compare songs across library editions without changing the stored track or queue.
const normalise=value=>String(value||'').normalize('NFKC').toLowerCase().replace(/[‘’ʼ]/g,"'").replace(/[“”]/g,'"').replace(/[‐‑‒–—]/g,'-').replace(/\s+/g,' ').trim();
const versionLabel=value=>/^(?:\d{4}\s+)?(?:re-?master(?:ed)?|live|acoustic|demo|mono|stereo|instrumental|radio edit|single (?:edit|version)|album version|original (?:mix|version)|extended (?:mix|version)|.*\bremix)\b/i.test(value);
const validArtistIdentity=value=>new RegExp('^plex://artist/[a-f0-9]{24}$','i').test(String(value||''))?String(value).toLowerCase():'';
const knownAliasName=value=>{const name=normalise(value);return name==='the london suede'?'suede':name;};
export function recommendationArtistResolver(tracks){
 const hints=new Map();for(const track of tracks){const identity=validArtistIdentity(track.artistIdentity);if(!identity)continue;for(const name of [track.artist??track.artist_name,...(Array.isArray(track.artistAliases)?track.artistAliases:[])]){const key=normalise(name);if(!key)continue;if(!hints.has(key))hints.set(key,new Set());hints.get(key).add(identity);}}
 return track=>{const explicit=validArtistIdentity(track.artistIdentity);if(explicit)return explicit;const name=normalise(track.artist??track.artist_name),ids=hints.get(name);return ids?.size===1?[...ids][0]:name;};
}
export function relatedSongKey(track,resolveArtist=track=>validArtistIdentity(track.artistIdentity)||normalise(track.artist??track.artist_name)) {
 let title=normalise(track.title??track.track_title),previous;
 do{previous=title;title=title.replace(/\s*[([]([^()[\]]+)[)\]]$/, (whole,label)=>versionLabel(label)?'':whole).trim();const suffix=title.match(/\s+-\s+(.+)$/);if(suffix&&versionLabel(suffix[1]))title=title.slice(0,suffix.index).trim();}while(title&&title!==previous);
 const artist=typeof resolveArtist==='function'?resolveArtist(track):validArtistIdentity(track.artistIdentity)||normalise(track.artist??track.artist_name);
 return artist&&title?JSON.stringify([artist,title]):'key:'+String(track.key??track.rating_key);
}
export function uniqueRelatedSongs(tracks,excluded=[]) {
 const resolve=recommendationArtistResolver([...tracks,...excluded]),seen=new Set(excluded.map(t=>relatedSongKey(t,resolve)));return tracks.filter(track=>{const key=relatedSongKey(track,resolve);if(seen.has(key))return false;seen.add(key);return true;});
}
const parse=value=>{try{return JSON.parse(value||'[]').map(s=>String(s).toLowerCase().trim());}catch{return [];}};
export function relatedLibraryTracks(db,user,seed,allowed=[],limit=24) {
 const tags=new Set(parse(seed.genres));
 const candidates=db.prepare(`SELECT m.rating_key key,m.track_title title,m.artist_name artist,m.album_name album,m.duration_ms duration,m.library_key library,m.genres,COALESCE(s.play_count,0) plays,COALESCE(s.skip_count,0) skips,
 COALESCE(s.manually_included,0) included,COALESCE(s.manually_excluded,0) excluded,COALESCE(s.excluded_from_smart,0) autoExcluded,
 COALESCE(a.manually_excluded,0) artistExcluded,COALESCE(a.excluded_from_smart,0) artistAutoExcluded,COALESCE(a.manually_included,0) artistIncluded
 FROM master_tracks m LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=? LEFT JOIN artist_stats a ON a.artist_name=m.artist_name AND a.user_plex_id=?
 WHERE m.rating_key!=? ORDER BY (m.artist_name=? COLLATE NOCASE) DESC,COALESCE(s.play_count,0),m.rating_key LIMIT 4000`).all(user,user,seed.rating_key,seed.artist_name).filter(t=>
  (!t.library||!allowed.length||allowed.includes(String(t.library)))&&(t.included||!t.excluded&&!t.autoExcluded&&(t.artistIncluded||!t.artistExcluded&&!t.artistAutoExcluded))
 ).map(t=>{const shared=parse(t.genres).filter(g=>tags.has(g)),same=t.artist.toLowerCase()===String(seed.artist_name).toLowerCase();return {...t,score:(same?2:0)+shared.length,reason:same?'More from '+seed.artist_name:shared.length?'Shared library genre: '+shared.slice(0,2).join(', '):''};})
 .filter(t=>t.score>0).sort((a,b)=>b.score-a.score||a.plays-b.plays||a.key.localeCompare(b.key)).map(({key,title,artist,album,duration,plays,skips,reason})=>({key,title,artist,album,duration,plays,skips,reason,basis:'metadata'}));
 return uniqueRelatedSongs(candidates,[seed]).slice(0,limit);
}
export function sonicLibraryTracks(db,user,seed,items,allowed=[],limit=24) {
 const seen=new Set([String(seed.rating_key)]),tracks=[];
 const row=db.prepare(`SELECT m.rating_key key,m.track_title title,m.artist_name artist,m.album_name album,m.duration_ms duration,m.library_key library,COALESCE(s.play_count,0) plays,COALESCE(s.skip_count,0) skips,
 COALESCE(s.manually_included,0) included,COALESCE(s.manually_excluded,0) excluded,COALESCE(s.excluded_from_smart,0) autoExcluded,
 COALESCE(a.manually_excluded,0) artistExcluded,COALESCE(a.excluded_from_smart,0) artistAutoExcluded,COALESCE(a.manually_included,0) artistIncluded
 FROM master_tracks m LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=? LEFT JOIN artist_stats a ON a.artist_name=m.artist_name AND a.user_plex_id=? WHERE m.rating_key=?`);
 for(const item of Array.isArray(items)?items:[]){const key=String(item.ratingKey||'');if(item.type!=='track'||seen.has(key)||!/^\d{1,20}$/.test(key))continue;seen.add(key);const t=row.get(user,user,key);if(!t)continue;const section=String(item.librarySectionID||t.library||'');if(!section||!allowed.includes(section)||t.library&&!allowed.includes(String(t.library)))continue;if(!t.included&&(t.excluded||t.autoExcluded||!t.artistIncluded&&(t.artistExcluded||t.artistAutoExcluded)))continue;
  const identity=knownAliasName(item.grandparentTitle)===knownAliasName(t.artist)?validArtistIdentity(item.grandparentGuid):'';
  tracks.push({key:t.key,title:t.title,artist:t.artist,album:t.album,duration:t.duration,plays:t.plays,skips:t.skips,...(identity?{artistIdentity:identity}:{}),basis:'sonic',reason:'Plex sonic match for '+seed.track_title});
 }
 const aliases=new Map();for(const t of tracks){if(!t.artistIdentity)continue;if(!aliases.has(t.artistIdentity))aliases.set(t.artistIdentity,new Set());aliases.get(t.artistIdentity).add(t.artist);}for(const t of tracks)if(t.artistIdentity)t.artistAliases=[...aliases.get(t.artistIdentity)];
 return uniqueRelatedSongs(tracks,[seed]).slice(0,limit);
}
