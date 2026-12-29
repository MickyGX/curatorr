// A track performer can differ from the Plex album artist (dialogue/compilations).
// Only attach a biography after both parent links agree with the requested artist.
export async function findArtistOverview(db,name,{fetchMetadata,namesMatch,libraries=[]}){
 const rows=db.prepare(`SELECT rating_key,track_title,album_name FROM (
 SELECT rating_key,track_title,album_name,ROW_NUMBER() OVER(PARTITION BY album_name ORDER BY track_title,rating_key) position
 FROM master_tracks WHERE artist_name=? COLLATE NOCASE) WHERE position=1 ORDER BY album_name LIMIT 8`).all(name);
 const signal=AbortSignal.timeout(10000),seen=new Set();
 for(const row of rows){if(signal.aborted)break;try{
  const track=await fetchMetadata(row.rating_key,{signal});
  if(track?.type!=='track'||String(track.ratingKey)!==String(row.rating_key)||!namesMatch(track.grandparentTitle,name)||libraries.length&&!libraries.map(String).includes(String(track.librarySectionID)))continue;
  const key=String(track.grandparentRatingKey||'');if(!/^\d{1,20}$/.test(key)||seen.has(key))continue;seen.add(key);
  const artist=await fetchMetadata(key,{signal});if(artist?.type==='artist'&&String(artist.ratingKey)===key&&namesMatch(artist.title,name)&&(!artist.librarySectionID||!libraries.length||libraries.map(String).includes(String(artist.librarySectionID))))return artist;
 }catch{/* Try a different album while the shared deadline permits. */}}
 return null;
}
