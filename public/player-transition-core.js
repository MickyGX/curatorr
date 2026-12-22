export const decodedBytes = buffer => buffer.length * buffer.numberOfChannels * 4;

export function transitionTiming({end,now,currentDuration,nextDuration,seconds=0,sameAlbum=false}) {
  const fade = sameAlbum ? 0 : Math.max(0,Math.min(Number(seconds)||0,currentDuration/2,nextDuration/2));
  const start = end-fade;
  return start>now+.05 ? {start,end,fade} : null;
}

export function createVoice(context,buffer,destination,{when=context.currentTime,offset=0,gain=1}={}) {
  const source=context.createBufferSource(),level=context.createGain();
  source.buffer=buffer;
  source.connect(level);level.connect(destination);level.gain.setValueAtTime(gain,when);
  source.start(when,offset);
  let stopped=false;
  return {source,level,buffer,when,offset,end:when+buffer.duration-offset,
    stop(){if(stopped)return;stopped=true;try{source.stop();}catch{}source.disconnect();level.disconnect();}};
}

// Linear complementary envelopes keep unity gain even for correlated tracks.
export function scheduleSuccessor(context,current,buffer,destination,timing) {
  const voice=createVoice(context,buffer,destination,{when:timing.start,gain:timing.fade?0:1});
  if(timing.fade){
    current.level.gain.cancelScheduledValues(timing.start);
    current.level.gain.setValueAtTime(1,timing.start);
    current.level.gain.linearRampToValueAtTime(0,timing.end);
    voice.level.gain.linearRampToValueAtTime(1,timing.end);
  }
  return voice;
}
