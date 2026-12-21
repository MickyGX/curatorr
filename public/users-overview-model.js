export function usersOverviewPage(users,{q='',role='all',period='30d',sort='plays',direction='desc',page=1}={}){
  period=['7d','30d','all'].includes(period)?period:'30d';
  const suffix=period==='all'?'All':period,field={plays:'plays'+suffix,skipRate:'skipRate'+suffix,artists:'uniqueArtists',tracks:'uniqueTracks',playlists:'playlistTotalCount',system:'systemPlaylistCount',personal:'userPlaylistCount',lidarrArtists:'lidarrArtistsAdded',lidarrAlbums:'lidarrAlbumsAdded',lidarrTracks:'lidarrTracksAdded',recent:'lastPlayAt',sync:'lastPlaylistSyncAt'}[sort];
  const term=String(q).trim().toLocaleLowerCase();
  const stamp=v=>Number.isFinite(Date.parse(v))?Date.parse(v):0;
  const rows=users.filter(u=>(role==='all'||u.role===role)&&(!term||[u.name,u.id,u.role].join(' ').toLocaleLowerCase().includes(term))).sort((a,b)=>{
    const diff=sort==='user'?String(a.name||a.id).localeCompare(String(b.name||b.id),undefined,{sensitivity:'base',numeric:true}):sort==='signIns'?Math.max(stamp(a.lastPlexLogin),stamp(a.lastCuratorrLogin))-Math.max(stamp(b.lastPlexLogin),stamp(b.lastCuratorrLogin)):Number(a[field]??-1)-Number(b[field]??-1);
    return diff*(direction==='asc'?1:-1)||String(a.name||a.id).localeCompare(String(b.name||b.id));
  });
  const total=rows.length,pages=Math.max(1,Math.ceil(total/20));page=Math.max(1,Math.min(pages,Math.floor(Number(page)||1)));
  return {rows:rows.slice((page-1)*20,page*20),total,pages,page,suffix,period};
}
