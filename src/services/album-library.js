export function getAlbumLibraryPage(db,userId,query={},favourites=[]){
 const q=String(query.q||'').trim().slice(0,150),filter=['played','unplayed','favourites'].includes(query.filter)?query.filter:'all',sort=['album','artist','plays','recent','tracks','duration'].includes(query.sort)?query.sort:'plays',direction=['asc','desc'].includes(query.direction)?query.direction:['album','artist'].includes(sort)?'asc':'desc';
 const params=[userId||''],where=["COALESCE(m.album_name,'')!=''"];
 if(q){where.push("(m.album_name LIKE ? ESCAPE '\\' OR m.artist_name LIKE ? ESCAPE '\\')");const term='%'+q.replace(/[\\%_]/g,'\\$&')+'%';params.push(term,term);}
 if(filter==='favourites'){where.push("EXISTS(SELECT 1 FROM json_each(?) f WHERE LOWER(m.artist_name)=LOWER(json_extract(f.value,'$.artist')) AND LOWER(m.album_name)=LOWER(json_extract(f.value,'$.album')))");params.push(JSON.stringify(favourites));}
 const grouped=`SELECT m.artist_name artist,m.album_name album,COUNT(*) tracks,COALESCE(SUM(m.duration_ms),0) duration,COALESCE(SUM(s.play_count),0) plays,COALESCE(SUM(s.skip_count),0) skips,MAX(s.last_played_at) recent FROM master_tracks m LEFT JOIN track_stats s ON s.plex_rating_key=m.rating_key AND s.user_plex_id=? WHERE ${where.join(' AND ')} GROUP BY m.artist_name,m.album_name`;
 const clause=' FROM ('+grouped+')'+(filter==='played'?' WHERE plays>0':filter==='unplayed'?' WHERE plays=0':'');
 const total=db.prepare('SELECT COUNT(*) n'+clause).get(...params).n,pages=Math.max(1,Math.ceil(total/20)),page=Math.min(pages,Math.max(1,parseInt(query.page)||1));
 const rows=db.prepare('SELECT *'+clause+' ORDER BY '+sort+(['album','artist'].includes(sort)?' COLLATE NOCASE':'')+' '+direction+',artist COLLATE NOCASE,album COLLATE NOCASE LIMIT 20 OFFSET ?').all(...params,(page-1)*20);
 return {rows,total,pages,page,q,filter,sort,direction};
}
