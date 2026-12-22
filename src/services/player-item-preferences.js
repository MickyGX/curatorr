export async function resolveRatedItem(db,config,selection,read){
 const {kind,key,artist,album}=selection||{},allowed=(config.plex?.libraries||[]).map(String);
 if(!['track','album','artist'].includes(kind))throw Error('Choose a track, artist or album.');
 let row;if(kind==='track'){if(!/^\d{1,20}$/.test(String(key||'')))throw Error('Invalid track.');row=db.prepare('SELECT rating_key FROM master_tracks WHERE rating_key=?').get(key);}else{
 if(typeof artist!=='string'||!artist.trim()||artist.length>300||kind==='album'&&(typeof album!=='string'||!album.trim()||album.length>300))throw Error('Invalid selection.');
 row=db.prepare(`SELECT rating_key FROM master_tracks WHERE artist_name=? COLLATE NOCASE ${kind==='album'?'AND album_name=? COLLATE NOCASE':''} AND rating_key!='' ORDER BY rating_key LIMIT 1`).get(artist,...(kind==='album'?[album]:[]));}
 if(!row)throw Error('This item is not in your stored music library.');
 const checked=async(id,type)=>{if(!/^\d{1,20}$/.test(String(id||'')))throw Error('Invalid Plex item.');const item=await read(String(id));if(item?.type!==type||String(item.ratingKey)!==String(id)||!allowed.includes(String(item.librarySectionID)))throw Error('This item is outside your configured music libraries.');return item;};
 const track=await checked(row.rating_key,'track');if(kind==='track')return track;
 return checked(kind==='album'?track.parentRatingKey:track.grandparentRatingKey,kind);
}
