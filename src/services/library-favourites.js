// Query only the signed-in listener's five-star Plex music, never the server owner's token.
export async function getLibraryFavourites(config,session,kind,{fetch:request=globalThis.fetch}={}){
 if((config.mediaServer?.type||'plex')!=='plex'||session.user?.source!=='plex'||!session.plexServerToken||session.previewUserId)throw Error('Sign in as your own Plex listener to see favourites.');
 const type={track:'10',artist:'8',album:'9'}[kind];if(!type)throw Error('Invalid favourite type.');
 let base=String(config.plex?.url||'').trim().replace(/\/+$/,'');if(!/^https?:\/\//i.test(base))base='http://'+base;
 const libraries=[...new Set((config.plex?.libraries||[]).map(String))];if(!libraries.length||libraries.some(id=>!/^\d{1,20}$/.test(id)))throw Error('Choose your Plex music libraries before viewing favourites.');
 const results=[],signal=AbortSignal.timeout(15000);
 for(const library of libraries){let start=0;for(let page=0;;page++){
  if(page>=100)throw Error('Too many favourites to load. Narrow your configured music libraries.');
  const url=new URL(base+'/library/sections/'+library+'/all');url.search=new URLSearchParams({type,userRating:'10','X-Plex-Container-Start':String(start),'X-Plex-Container-Size':'500'}).toString();
  const response=await request(url,{headers:{Accept:'application/json','X-Plex-Token':session.plexServerToken},redirect:'error',signal});if(!response.ok)throw Error('Plex favourites could not be loaded. Please try again.');
  const container=(await response.json())?.MediaContainer,items=container?.Metadata??[],total=Number(container?.totalSize??container?.size);
  if(!container||!Array.isArray(items)||!Number.isInteger(total)||total<0||(!items.length&&start<total))throw Error('Plex returned an incomplete favourites list. Please try again.');
  for(const item of items){if(item.type===kind&&Number(item.userRating)===10&&(!item.librarySectionID||String(item.librarySectionID)===library))results.push({key:String(item.ratingKey||''),artist:String(kind==='artist'?item.title:item.parentTitle||''),album:String(item.title||'')});}
  start+=items.length;if(start>=total)break;
 }
 }
 return results;
}
export function includeFavouriteArtists(db,profiles,items){
 const names=new Set(items.map(i=>i.artist.toLowerCase())),byName=new Map(profiles.map(a=>[a.artist_name.toLowerCase(),a]));
 for(const row of db.prepare("SELECT DISTINCT artist_name FROM master_tracks WHERE COALESCE(artist_name,'')!=''").all()){const key=row.artist_name.toLowerCase();if(names.has(key)&&!byName.has(key))byName.set(key,{artist_name:row.artist_name,total_plays:0,total_skips:0,skip_streak:0});}
 return [...byName.values()].filter(a=>names.has(a.artist_name.toLowerCase()));
}
