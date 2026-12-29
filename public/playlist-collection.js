export function playlistGroup(data){return data.playlistSourceType||data.playlistSourceRef||data.playlistType==='external'?'imported':'generated';}
export function playlistMatches(data,{scope='all',search=''}={}) {
 const group=playlistGroup(data),match=scope==='all'||scope===group||scope==='shared'&&data.playlistAudience==='global'||scope==='attention'&&Number(data.playlistMissingCount)>0;
 return match&&String(data.plTitle||'').toLocaleLowerCase().includes(search.trim().toLocaleLowerCase());
}
export function comparePlaylists(a,b,sort='recent') {
 return (sort==='title'?String(a.plTitle||'').localeCompare(String(b.plTitle||'')):sort==='tracks'?Number(b.playlistTrackCount||0)-Number(a.playlistTrackCount||0):Number(b.playlistUpdatedAt||0)-Number(a.playlistUpdatedAt||0))||String(a.plTitle||'').localeCompare(String(b.plTitle||''));
}
