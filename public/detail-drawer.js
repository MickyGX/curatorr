// One identity header for native Library and fetched item detail cards.
(() => {
 window.CuratorrDetailDrawer={prepare(root){
  if(!document.body.classList.contains('ui-next'))return;
  const header=root.querySelector('.plex-modal-header'),poster=root.querySelector('.plex-modal-poster');
  if(!header||!poster||header.querySelector('.b-detail-identity'))return;
  const identity=document.createElement('div'),copy=document.createElement('div');
  identity.className='b-detail-identity';copy.className='b-detail-identity-copy';
  for(const node of [root.querySelector('.plex-pills:not(.plex-pills--stats)'),header.querySelector('.plex-modal-title'),header.querySelector('.plex-modal-subtitle')])if(node)copy.append(node);
  identity.append(poster,copy);header.append(identity);
 }};
})();
