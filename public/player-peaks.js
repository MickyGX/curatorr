// Reuse already prepared PCM only. Never fetch or decode for the display.
const cache=new WeakMap();
export function preparedPeaks(buffer){
 if(!buffer||typeof buffer.getChannelData!=='function'||!Number.isInteger(buffer.length)||buffer.length<1||buffer.numberOfChannels<1||buffer.numberOfChannels>8)return null;
 if(cache.has(buffer))return cache.get(buffer);
 const count=Math.min(128,buffer.length),peaks=new Array(count).fill(0);
 for(let channel=0;channel<buffer.numberOfChannels;channel++){
  const data=buffer.getChannelData(channel);for(let bin=0;bin<count;bin++){const start=Math.floor(bin*buffer.length/count),end=Math.floor((bin+1)*buffer.length/count);let peak=peaks[bin];for(let at=start;at<end;at++){const value=Math.abs(data[at]);if(Number.isFinite(value)&&value>peak)peak=value;}peaks[bin]=Math.min(1,peak);}
 }
 const maximum=Math.max(...peaks);const result=Object.freeze(peaks.map(value=>maximum>0?Math.round(value/maximum*1000)/1000:0));cache.set(buffer,result);return result;
}
