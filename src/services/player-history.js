import {recordPlayEvent, resolveUserSmartConfig, classifyTier, updateTrackStats, updateArtistStats} from '../db.js';

// One durable row per browser play. Cumulative updates are idempotent. Stats are
// credited once when that play finishes, preserving older imported counters.
export function createPlayerHistory(db) {
  db.exec(`CREATE TABLE IF NOT EXISTS browser_player_sessions (
    id TEXT PRIMARY KEY, user_id TEXT NOT NULL, rating_key TEXT NOT NULL,
    started_at INTEGER NOT NULL, updated_at INTEGER NOT NULL,
    duration_ms INTEGER NOT NULL, listened_ms INTEGER NOT NULL DEFAULT 0,
    sequence INTEGER NOT NULL DEFAULT -1, state TEXT NOT NULL DEFAULT 'playing',
    event_id INTEGER, closed INTEGER NOT NULL DEFAULT 0
  )`);
  return {
    get(id) { return db.prepare('SELECT * FROM browser_player_sessions WHERE id=?').get(id); },
    start({id,user,key,duration,now=Date.now()}) {
      db.prepare('INSERT OR IGNORE INTO browser_player_sessions(id,user_id,rating_key,started_at,updated_at,duration_ms) VALUES(?,?,?,?,?,?)').run(id,user,key,now,now,Math.max(0,Math.floor(duration)));
      const row=this.get(id);
      if(row.user_id!==user||row.rating_key!==key)throw Error('Playback session unavailable.');
      return row;
    },
    report({id,user,sequence,listenedMs,state,config,now=Date.now()}) {
      return db.transaction(()=>{
        const row=this.get(id);
        if(!row||row.user_id!==user)throw Error('Playback session unavailable.');
        if(row.closed||sequence<=row.sequence)return {ok:true,duplicate:true,listenedMs:row.listened_ms,eventId:row.event_id};
        const track=db.prepare('SELECT * FROM master_tracks WHERE rating_key=?').get(row.rating_key);
        if(!track)throw Error('Track unavailable.');
        // A seek jump cannot claim a song's duration in a few seconds. Paused
        // intervals provide no listening budget; the client also measures audio progress.
        const allowance=row.state==='playing'?Math.max(0,now-row.updated_at)+1000:1000;
        const heard=Math.floor(Math.min(row.duration_ms||Infinity,Math.max(row.listened_ms,Math.min(listenedMs,row.listened_ms+allowance))));
        const endedAt=heard>row.listened_ms?now:row.updated_at;
        const closed=state==='finished',smart=resolveUserSmartConfig(db,config,user),isSkip=classifyTier(heard,row.duration_ms,smart)==='skip';
        let eventId=row.event_id;
        if(heard>=1000){
          if(!eventId)eventId=Number(recordPlayEvent(db,{userPlexId:user,plexRatingKey:row.rating_key,trackTitle:track.track_title,artistName:track.artist_name,albumName:track.album_name,libraryKey:track.library_key,startedAt:row.started_at,endedAt,durationMs:heard,trackDurationMs:row.duration_ms,isSkip,eventSource:'curatorr_player',sessionKey:'browser:'+id}));
          else db.prepare('UPDATE play_events SET duration_ms=?,ended_at=?,is_skip=? WHERE id=? AND user_plex_id=? AND session_key=?').run(heard,endedAt,isSkip?1:0,eventId,user,'browser:'+id);
          if(closed){
            const result=updateTrackStats(db,{userPlexId:user,plexRatingKey:row.rating_key,trackTitle:track.track_title,artistName:track.artist_name,albumName:track.album_name,listenedMs:heard,trackDurationMs:row.duration_ms,playedAt:endedAt,songSkipLimit:Number(smart.songSkipLimit)||3,smartConfig:smart});
            if(track.artist_name)updateArtistStats(db,{userPlexId:user,artistName:track.artist_name,isSkip:result.isSkip,playedAt:endedAt,scoreDelta:result.scoreDelta});
          }
        }
        db.prepare('UPDATE browser_player_sessions SET listened_ms=?,updated_at=?,sequence=?,state=?,event_id=?,closed=? WHERE id=?').run(heard,now,sequence,state,eventId,closed?1:0,id);
        return {ok:true,listenedMs:heard,eventId,finished:closed};
      })();
    }
  };
}
