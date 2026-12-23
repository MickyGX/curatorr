// Playback belongs to the signed-in listener, never the server administrator.
export function playerAccess(config,session){
 if((config.mediaServer?.type||'plex')!=='plex')return {mode:'unsupported',message:'Listening Room playback currently supports Plex. You can still browse your stored music.'};
 if(session.user?.source!=='plex'||!session.plexServerToken)return {mode:'sign-in',message:'The server administrator account manages Curatorr. Sign in with your Plex music account to play music, save listening history and rate tracks.',href:'/auth/plex'};
 if(session.previewUserId)return {mode:'preview',message:'You are previewing another listener. Leave listener preview and sign in with your own Plex account to play music.'};
 return {mode:'ready',message:''};
}
