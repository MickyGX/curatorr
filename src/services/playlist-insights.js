// Insights describe the stored playlist and the selected listener's recorded data.
// Ownership is checked before any counters are returned. No provider calls or writes.
export function getPlaylistInsights(db, ownerId, playlistKey, listenerId = ownerId) {
  const playlist = db.prepare('SELECT playlist_key FROM user_generated_playlists WHERE user_plex_id=? AND playlist_key=?').get(ownerId, playlistKey);
  if (!playlist) return null;
  const tracks = db.prepare(`SELECT p.rating_key key,
      COALESCE(NULLIF(p.artist_name,''),m.artist_name,'') artist,
      COALESCE(NULLIF(p.duration_ms,0),m.duration_ms,0) duration,
      COALESCE(s.tier,'curatorr') tier,COALESCE(s.manually_included,0) pinned,
      COALESCE(s.excluded_from_smart,0) excluded,
      COALESCE(s.play_count,0) plays,COALESCE(s.skip_count,0) skips,
      EXISTS(SELECT 1 FROM play_events e WHERE e.user_plex_id=? AND e.plex_rating_key=p.rating_key AND e.is_skip=0) heard
    FROM playlist_tracks p LEFT JOIN master_tracks m ON m.rating_key=p.rating_key
    LEFT JOIN track_stats s ON s.plex_rating_key=p.rating_key AND s.user_plex_id=?
    WHERE p.user_plex_id=? AND p.playlist_key=?`).all(listenerId,listenerId,ownerId,playlistKey);
  const tiers = {belter:0,decent:0,'half-decent':0,skip:0,unranked:0};
  const ratingPoints={belter:10,decent:7.5,'half-decent':2.5,skip:0};
  let heard=0,duration=0,durationCoverage=0,pinned=0,excluded=0;
  const artists = new Set();
  for (const track of tracks) {
    if (track.heard) heard++;
    if (track.duration>0) { duration+=track.duration; durationCoverage++; }
    if (track.artist.trim()) artists.add(track.artist.trim().toLowerCase());
    if (track.pinned) pinned++; if (track.excluded) excluded++;
    const tier = track.excluded ? 'skip' : Object.hasOwn(ratingPoints,track.tier) ? track.tier : track.skips > 0 ? 'half-decent' : track.plays > 0 ? 'decent' : 'unranked';
    tiers[tier]++;
  }
  // A new presentation of the existing categorical ratings, one vote per track.
  // Unranked tracks do not depress the score; coverage is returned explicitly.
  const rated=tracks.length-tiers.unranked;
  const blendedRating=rated?Math.round(Object.entries(ratingPoints).reduce((sum,[tier,points])=>sum+tiers[tier]*points,0)/rated*10)/10:null;
  return {basis:'stored-playlist',tracks:tracks.length,heard,heardPercent:tracks.length?Math.round(heard/tracks.length*100):null,
    duration,durationCoverage,artists:artists.size,pinned,excluded,tiers,rated,blendedRating};
}
