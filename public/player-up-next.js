// Both player sizes render the engine's next automatic choice, never a guessed queue offset.
export function renderUpNext({button,image,label,title},state){
 const track=state.upNext,message=state.upNextLabel||'End of queue';
 label.textContent=message;title.textContent=track?[track.title,track.artist].filter(Boolean).join(' · '):'';
 button.hidden=!state.track;button.setAttribute('aria-label',(track?message+': '+title.textContent:message)+'. Open queue');button.title=track?title.textContent:message;
 if(track){const src='/api/music/thumb/track/'+encodeURIComponent(track.key);if(image.getAttribute('src')!==src){image.hidden=false;image.src=src;image.onerror=()=>image.hidden=true;}}else image.hidden=true;
}
