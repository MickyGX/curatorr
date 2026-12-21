export function buildHistoryJournal(db,userId,query={},now=Date.now()) {
  const days=['7','30','90'].includes(String(query.days))?Number(query.days):30;
  const search=String(query.q||'').trim().slice(0,150),outcome=['played','skipped'].includes(query.outcome)?query.outcome:'all';
  const where=['user_plex_id=?','started_at>=?','started_at<=?'],params=[userId||'',now-days*86400000,now];
  if(search){where.push("(track_title LIKE ? ESCAPE '\\' OR artist_name LIKE ? ESCAPE '\\' OR album_name LIKE ? ESCAPE '\\')");const value='%'+search.replace(/[\\%_]/g,'\\$&')+'%';params.push(value,value,value);}
  if(outcome!=='all')where.push(outcome==='skipped'?'is_skip=1':'COALESCE(is_skip,0)=0');
  const clause=' FROM play_events WHERE '+where.join(' AND ');
  const stats=db.prepare('SELECT COUNT(*) total,COALESCE(SUM(duration_ms),0) duration,COUNT(DISTINCT artist_name) artists,COALESCE(SUM(CASE WHEN is_skip=1 THEN 1 ELSE 0 END),0) skips'+clause).get(...params);
  const pages=Math.max(1,Math.ceil(stats.total/30)),page=Math.min(pages,Math.max(1,parseInt(query.page)||1));
  const rows=db.prepare('SELECT id,plex_rating_key key,track_title title,artist_name artist,album_name album,started_at at,duration_ms duration,is_skip skip,event_source source'+clause+' ORDER BY started_at DESC,id DESC LIMIT 30 OFFSET ?').all(...params,(page-1)*30);
  return {days,search,outcome,stats,rows,page,pages};
}
