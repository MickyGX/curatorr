import {getPopularPlaylists} from './overview-playlists.js';
const DAY = 86400000;
export const EDITORIAL_PERIODS = { '7d':7, '30d':30, '3m':91, '12m':365, all:null };

// The editorial pages share event definitions and the selected listener's scope.
// Skips are listening events; stored duration is not an estimate of track length.
export function buildListeningEditorial(db, userId, now = Date.now(), { discovery = false, overview = false, trackLists = false, playlistOwner = userId, periodDefinitions = EDITORIAL_PERIODS, alignDays = false, config = {} } = {}) {
  const events = userId ? db.prepare(`SELECT plex_rating_key key,artist_name artist,album_name album,
    started_at at,duration_ms duration,is_skip skip,event_source source FROM play_events
    WHERE user_plex_id=? AND started_at<=? ORDER BY started_at`).all(userId,now) : [];
  const library = db.prepare('SELECT COUNT(*) total FROM master_tracks').get().total;
  const heard = userId ? db.prepare(`SELECT COUNT(DISTINCT m.rating_key) total FROM master_tracks m
    JOIN play_events p ON p.plex_rating_key=m.rating_key WHERE p.user_plex_id=? AND p.started_at<=?`).get(userId,now).total : 0;
  const countBy = (rows,key) => {
    const counts = new Map();
    for (const row of rows) { const value=key(row); if (value) counts.set(value,(counts.get(value)||0)+1); }
    return [...counts].sort((a,b)=>b[1]-a[1] || a[0].localeCompare(b[0]));
  };
  const periods = Object.fromEntries(Object.entries(periodDefinitions).map(([period,days])=>{
    const today=new Date(now);today.setUTCHours(0,0,0,0);
    const since = days ? alignDays ? +today-(days-1)*DAY : now-days*DAY : (events[0]?.at || now);
    const rows=events.filter(e=>e.at>=since), previous=days?events.filter(e=>e.at>=since-days*DAY&&e.at<since):[];
    const artists=countBy(rows,e=>e.artist), previousArtists=new Map(countBy(previous,e=>e.artist));
    const albumArtworkCandidates=countBy(rows,e=>JSON.stringify([e.artist||'',e.album||''])).slice(0,24).map(([key,plays])=>({artist:JSON.parse(key)[0],album:JSON.parse(key)[1],plays}));
    const albums=albumArtworkCandidates.slice(0,6);
    const hours=Array(24).fill(0); for(const row of rows) hours[new Date(row.at).getUTCHours()]++;
    const dayMap=new Map(countBy(rows,e=>new Date(e.at).toISOString().slice(0,10)));
    const start=new Date(since);start.setUTCHours(0,0,0,0);
    const end=new Date(now);end.setUTCHours(0,0,0,0);
    const dayCount=Math.round((end-start)/DAY)+1, bucket=alignDays?1:Math.max(1,Math.ceil(dayCount/40));
    const daily=[];
    for(let i=0;i<dayCount;i+=bucket){let plays=0;for(let j=0;j<bucket&&i+j<dayCount;j++)plays+=dayMap.get(new Date(+start+(i+j)*DAY).toISOString().slice(0,10))||0;daily.push({at:+start+i*DAY,plays});}
    return [period,{period,days,since,until:now,total:rows.length,previousTotal:previous.length,
      duration:rows.reduce((s,e)=>s+Math.max(0,Number(e.duration)||0),0),skips:rows.filter(e=>e.skip).length,
      tracks:new Set(rows.map(e=>e.key).filter(Boolean)).size,artistCount:artists.length,albumCount:new Set(rows.filter(e=>e.album).map(e=>JSON.stringify([e.artist,e.album]))).size,
      artistArtworkCandidates:artists.slice(0,24).map(([artist,plays])=>({artist,plays})),
      albumArtworkCandidates,
      artists:artists.slice(0,6).map(([artist,plays])=>({artist,plays})),albums,daily,bucket,
      peakHour:rows.length?hours.indexOf(Math.max(...hours)):null,
      trendArtworkCandidates:days?artists.map(([artist,current])=>({artist,current,previous:previousArtists.get(artist)||0})).sort((a,b)=>(b.current-b.previous)-(a.current-a.previous)||b.current-a.current).slice(0,24):[],
      trends:days?artists.map(([artist,current])=>({artist,current,previous:previousArtists.get(artist)||0})).sort((a,b)=>(b.current-b.previous)-(a.current-a.previous)||b.current-a.current).slice(0,5):[],
      sources:countBy(rows,e=>e.source||'Unknown').map(([source,plays])=>({source,plays}))}];
  }));
  const rediscoveryArtworkCandidates=userId?db.prepare(`SELECT m.rating_key key,m.track_title title,m.artist_name artist,m.album_name album,
    s.play_count plays,s.last_played_at lastPlayed FROM master_tracks m JOIN track_stats s ON s.plex_rating_key=m.rating_key
    AND s.user_plex_id=? WHERE s.play_count>=3 AND s.last_played_at<? AND s.manually_excluded=0
    ORDER BY s.play_count DESC,m.track_title LIMIT ?`).all(userId,now-90*DAY,(discovery||overview||trackLists)?24:4):[];
  const rediscovery=rediscoveryArtworkCandidates.slice(0,4);
  const freshArtworkCandidates=discovery ? db.prepare(`SELECT m.artist_name artist,m.album_name album,COUNT(*) tracks,MAX(m.library_added_at) added
    FROM master_tracks m WHERE m.album_name IS NOT NULL AND m.album_name!='' AND NOT EXISTS
    (SELECT 1 FROM play_events p WHERE p.user_plex_id=? AND p.artist_name=m.artist_name AND p.album_name=m.album_name AND p.started_at<=?)
    GROUP BY m.artist_name,m.album_name ORDER BY added DESC,m.album_name LIMIT 24`).all(userId||'',now):[];
  const fresh=freshArtworkCandidates.slice(0,8);
  const recentArtworkCandidates=(overview||trackLists)&&userId?db.prepare('SELECT plex_rating_key key,track_title title,artist_name artist,album_name album,started_at at,duration_ms duration,is_skip skip FROM play_events WHERE user_plex_id=? AND started_at<=? ORDER BY started_at DESC,id DESC LIMIT 24').all(userId,now):[];
  const recent=recentArtworkCandidates.slice(0,6);
  const playlists=overview&&playlistOwner?db.prepare('SELECT playlist_title title,track_count tracks,missing_count missing,last_synced_at synced FROM user_generated_playlists WHERE user_plex_id=? AND active=1 ORDER BY last_synced_at DESC,playlist_key LIMIT 4').all(playlistOwner):[];
  const popularPlaylists=overview?getPopularPlaylists(db,playlistOwner,userId,config):[];
  return {popularPlaylists,periods,library,heard,rediscovery,rediscoveryArtworkCandidates,fresh,freshArtworkCandidates,recent,recentArtworkCandidates,playlists};
}
