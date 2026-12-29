export const browserClientId=id=>'curatorr-browser-'+id;
export function isBrowserPlaybackEcho(db,{user,key,client}){
 const match=/^curatorr-browser-([a-f0-9]{32})$/.exec(String(client||''));if(!match)return false;
 try{return !!db.prepare('SELECT 1 FROM browser_player_sessions WHERE id=? AND user_id=? AND rating_key=?').get(match[1],String(user),String(key));}catch{return false;}
}
// Off by default. Preview egress continues to block timeline writes until a separately
// authorised integration test proves Plex credit/reconciliation behaviour.
export async function reportPlexPlayback({enabled=false,config,session,id,key,position=0,duration=0,state,fetch:request=globalThis.fetch,buildAppApiUrl,buildPlexAuthHeaders}){
 if(!enabled)return 'disabled';if(session.user?.source!=='plex'||!session.plexServerToken||session.previewUserId)throw Error('Own Plex listener required');
 const headers=buildPlexAuthHeaders(session.plexServerToken,{Accept:'application/json','X-Plex-Client-Identifier':browserClientId(id),'X-Plex-Product':'Curatorr Browser'});
 const metadata=await request(buildAppApiUrl(config.plex.url,'library/metadata/'+key),{headers,redirect:'error',signal:AbortSignal.timeout(8000)});if(!metadata.ok)throw Error('Plex report identity unavailable');const track=(await metadata.json())?.MediaContainer?.Metadata?.[0];if(track?.type!=='track'||String(track.ratingKey)!==String(key)||!(config.plex.libraries||[]).map(String).includes(String(track.librarySectionID)))throw Error('Plex report outside configured library');
 const url=new URL(buildAppApiUrl(config.plex.url,':/timeline'));url.search=new URLSearchParams({ratingKey:String(key),key:'/library/metadata/'+key,state:state==='finished'?'stopped':state,time:String(Math.floor(Math.max(0,Math.min(Number(position)||0,duration||Infinity)))),duration:String(Math.max(0,duration)),session:browserClientId(id)}).toString();
 const response=await request(url,{headers,method:'GET',redirect:'error',signal:AbortSignal.timeout(8000)});if(!response.ok)throw Error('Plex report not confirmed');return 'sent';
}
