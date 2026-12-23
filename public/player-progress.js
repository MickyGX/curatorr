export function progressPath(playing,peaks){
  if(Array.isArray(peaks)&&peaks.length>1&&peaks.length<=128&&peaks.every(value=>typeof value==='number'&&Number.isFinite(value)&&value>=0&&value<=1))return peaks.map((value,i)=>{const x=(i*800/(peaks.length-1)).toFixed(2),height=Math.max(.5,value*17);return 'M'+x+' '+(20-height).toFixed(2)+' L'+x+' '+(20+height).toFixed(2);}).join(' ');
  if(!playing)return 'M0 20 L800 20';
  let path='';for(let x=0;x<=800;x+=2)path+=(x?' L':'M')+x+' '+(20+Math.sin(x*Math.PI/40)*7).toFixed(2);
  return path;
}
