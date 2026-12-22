import {getRoomTracks} from './listening-room.js';
const tags=value=>{try{return JSON.parse(value||'[]').map(t=>String(t).toLowerCase().trim()).filter(Boolean);}catch{return [];}};

export function getPlayerSelection(db,user,{kind,key,artist,album}) {
  if(!user)return {tracks:[],label:'Sign in to listen'};
  if(kind==='context'&&['recent','favourites','rediscover','unheard'].includes(key)){
   const tracks=[];for(let offset=0;offset<=5000;offset+=100){const page=getRoomTracks(db,user,{source:key,offset,limit:100});tracks.push(...page);if(page.length<100)break;}if(tracks.length>5000)throw Error('This context exceeds the 5,000-track queue limit. Choose a saved playlist or a narrower Library selection.');return {tracks,label:({recent:'Recent listening',favourites:'Most played',rediscover:'Rediscovery',unheard:'Unheard by you'})[key]};
  }
  if(kind==='track')return {tracks:key?getRoomTracks(db,user,{source:'all',key,limit:1}):[],label:'From your library'};
  if(kind==='playlist'){
    const playlist=db.prepare('SELECT playlist_title title,audience FROM user_generated_playlists WHERE user_plex_id=? AND playlist_key=?').get(user,key);
    if(!playlist)return {tracks:[],label:'Playlist unavailable'};
    const tracks=[];for(let offset=0;offset<=5000;offset+=100){const page=getRoomTracks(db,user,{playlist:key,limit:100,offset});tracks.push(...page);if(page.length<100)break;}
    if(tracks.length>5000)throw Error('Playlist exceeds the 5,000-track queue limit. Choose a smaller selection.');return {tracks,label:playlist.title+' · '+({personal:'Personal',blend:'Blend',global:'Global'}[playlist.audience]||'Personal')};
  }
  if(!artist||(kind==='album'&&!album))return {tracks:[],label:'Selection unavailable'};
  const rows=(name,record='',limit=100)=>db.prepare(`SELECT m.rating_key key,m.track_title title,m.artist_name artist,m.album_name album,m.duration_ms duration,COALESCE(s.play_count,0) plays,COALESCE(s.skip_count,0) skips FROM master_tracks m LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=? WHERE m.artist_name=? COLLATE NOCASE ${record?'AND m.album_name=? COLLATE NOCASE':''} ORDER BY ${record?'m.file_path,m.rating_key':'RANDOM()'} LIMIT ?`).all(user,name,...(record?[record]:[]),limit);
  if(kind==='album'){const tracks=rows(artist,album,5001);if(tracks.length>5000)throw Error('Album exceeds the 5,000-track queue limit.');return {tracks,label:album+' · '+artist};}
  if(kind!=='artist')return {tracks:[],label:'Selection unavailable'};
  const seed=rows(artist,'',30);if(!seed.length)return {tracks:[],label:'No artist tracks in your library'};
  const artistTags=db.prepare('SELECT artist_name name,tags FROM artist_tags').all();
  const seedTags=new Set(tags(artistTags.find(a=>a.name.toLowerCase()===artist.toLowerCase())?.tags));
  if(!seedTags.size)for(const row of db.prepare('SELECT genres FROM master_tracks WHERE artist_name=? COLLATE NOCASE LIMIT 20').all(artist))for(const tag of tags(row.genres))seedTags.add(tag);
  const related=artistTags.filter(a=>a.name.toLowerCase()!==artist.toLowerCase()).map(a=>{const set=new Set(tags(a.tags)),overlap=[...set].filter(t=>seedTags.has(t)).length;return {name:a.name,score:overlap/(seedTags.size+set.size-overlap||1)};}).filter(a=>a.score>0).sort((a,b)=>b.score-a.score||a.name.localeCompare(b.name));
  // Fall back to actual library genres when detailed artist tags are absent.
  if(!related.length&&seedTags.size){for(const a of db.prepare('SELECT artist_name name,genres FROM master_tracks WHERE artist_name!=? COLLATE NOCASE GROUP BY artist_name').all(artist)){const set=new Set(tags(a.genres)),overlap=[...set].filter(t=>seedTags.has(t)).length;if(overlap)related.push({name:a.name,score:overlap/(seedTags.size+set.size-overlap)});}related.sort((a,b)=>b.score-a.score||a.name.localeCompare(b.name));}
  const similar=[];const names=[];
  for(const a of related){if(names.length===8)break;if(db.prepare('SELECT 1 FROM artist_stats WHERE user_plex_id=? AND artist_name=? COLLATE NOCASE AND (manually_excluded=1 OR excluded_from_smart=1) AND manually_included=0').get(user,a.name))continue;const tracks=rows(a.name,'',8).filter(t=>!db.prepare('SELECT 1 FROM track_stats WHERE user_plex_id=? AND plex_rating_key=? AND (manually_excluded=1 OR excluded_from_smart=1) AND manually_included=0').get(user,t.key));if(tracks.length){names.push(a.name);similar.push(...tracks);}}
  for(let i=similar.length-1;i>0;i--){const j=Math.floor(Math.random()*(i+1));[similar[i],similar[j]]=[similar[j],similar[i]];}
  const tracks=[];while(seed.length||similar.length){if(seed.length)tracks.push(seed.shift());tracks.push(...similar.splice(0,2));}
  return {tracks:tracks.slice(0,90),label:artist+' radio',radio:{seed:artist,similar:names,basis:'Shared stored artist tags or library genres',message:names.length?'Includes similar artists in your library.':'No matching similar artists found in your library; playing this artist.'}};
}
