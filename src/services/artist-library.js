// Presentation only: artist ratings and playlist behavior remain unchanged.
export function getArtistLibraryPage(artists, query = {}) {
  const q = String(query.q || '').trim().slice(0, 150);
  const filter = ['all', 'played', 'skipped', 'belter', 'favourites'].includes(query.filter) ? query.filter : 'all';
  const tier = ['all','belter','decent','half-decent','skip','curatorr'].includes(query.tier) ? query.tier : 'all';
  const sort = ['artist', 'plays', 'skips', 'streak', 'status'].includes(query.sort) ? query.sort : 'plays';
  const direction = ['asc', 'desc'].includes(query.direction) ? query.direction : sort === 'artist' ? 'asc' : 'desc';
  const weights = { skip: 1, 'half-decent': 2, decent: 3, curatorr: 4, belter: 5 };
  const value = a => sort === 'artist' ? a.artist_name : sort === 'status' ? weights[a.curatorrTier?.key] || 0 : Number(a[{plays:'total_plays',skips:'total_skips',streak:'skip_streak'}[sort]] || 0);
  const rows = artists.filter(a => {
    if (tier !== 'all' && a.curatorrTier?.key !== tier) return false;
    if (q && !(a.artist_name + ' ' + (a.curatorrTier?.label || '')).toLocaleLowerCase().includes(q.toLocaleLowerCase())) return false;
    return filter === 'played' ? Number(a.total_plays) > 0 : filter === 'skipped' ? Number(a.total_skips) > 0 || Number(a.skip_streak) > 0 : filter === 'belter' ? a.curatorrTier?.key === 'belter' : true;
  }).sort((a,b) => {
    const av = value(a), bv = value(b);
    const result = sort === 'artist' ? String(av).localeCompare(String(bv), undefined, {sensitivity:'base'}) : av - bv;
    return result * (direction === 'asc' ? 1 : -1) || a.artist_name.localeCompare(b.artist_name);
  });
  const total = rows.length, pages = Math.max(1, Math.ceil(total / 20));
  const page = Math.max(1, Math.min(pages, Math.floor(Number(query.page) || 1)));
  return {rows:rows.slice((page-1)*20,page*20),total,pages,page,q,filter,tier,sort,direction,artistCount:artists.length};
}
