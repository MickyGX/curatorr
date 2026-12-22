// Both player sizes render the engine's next automatic choice, never a guessed queue offset.
export function renderUpNext({button,image,label,title,artist},state){
 const track=state.upNext,message=state.upNextLabel||'End of queue';
 const description=track?[track.title,track.artist].filter(Boolean).join(' · '):'';label.textContent=message;title.textContent=track?(artist?track.title:description):'';if(artist){artist.textContent=track?.artist||'';artist.hidden=!track?.artist;}
 button.hidden=!state.track;button.setAttribute('aria-label',(track?message+': '+description:message)+'. Open queue');button.title=track?description:message;
 if(track){const src='/api/music/thumb/track/'+encodeURIComponent(track.key);if(image.getAttribute('src')!==src){image.hidden=false;image.src=src;image.onerror=()=>image.hidden=true;}}else image.hidden=true;
}
