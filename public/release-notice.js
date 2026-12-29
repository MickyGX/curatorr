export function releaseNotice(data={}){
  const current=String(data.current||'').trim(),latest=String(data.latest||'').trim();
  const parse=value=>value.match(/^v?(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$/);
  const installed=parse(current),published=parse(latest);
  if(!installed||!published||published[4])return {state:'unknown',current,latest};
  let comparison=0;for(let i=1;i<=3;i++){comparison=Number(published[i])-Number(installed[i]);if(comparison)break;}
  const available=comparison>0||(comparison===0&&Boolean(installed[4]));
  return {state:available?'available':'current',current,latest,href:'https://github.com/MickyGX/curatorr/releases/tag/'+encodeURIComponent(latest.startsWith('v')?latest:'v'+latest)};
}
