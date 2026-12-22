export function progressPath(playing){
  if(!playing)return 'M0 20 L800 20';
  let path='';for(let x=0;x<=800;x+=2)path+=(x?' L':'M')+x+' '+(20+Math.sin(x*Math.PI/40)*7).toFixed(2);
  return path;
}
