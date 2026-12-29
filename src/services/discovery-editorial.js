// Reading Discovery must not rebuild recommendations or call external services.
export function getDiscoveryRecommendations(db,userId,{includeSimilar=true,limit=10}={}) {
 if(!userId)return [];
 const count=Number.isInteger(limit)?Math.max(1,Math.min(24,limit)):10;
 return db.prepare(`SELECT artist_name artist,total_score score,status,source FROM suggested_artists
 WHERE user_plex_id=? AND status!='dismissed' AND (? OR source!='lastfm-similar')
 ORDER BY total_score DESC,artist_name LIMIT ?`).all(userId,Number(includeSimilar),count);
}
