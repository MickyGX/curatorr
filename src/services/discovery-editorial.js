// Reading Discovery must not rebuild recommendations or call external services.
export function getDiscoveryRecommendations(db,userId,{includeSimilar=true}={}) {
 if(!userId)return [];
 return db.prepare(`SELECT artist_name artist,total_score score,status,source FROM suggested_artists
 WHERE user_plex_id=? AND status!='dismissed' AND (? OR source!='lastfm-similar')
 ORDER BY total_score DESC,artist_name LIMIT 10`).all(userId,Number(includeSimilar));
}
