(() => {
 const rows=[...document.querySelectorAll('[data-room-index]')];let selected=0;
 const status=text=>{document.getElementById('room-status').textContent=text;};
 function select(index){if(!rows.length)return;selected=(index+rows.length)%rows.length;const row=rows[selected];rows.forEach((item,i)=>item.classList.toggle('is-selected',i===selected));document.getElementById('room-title').textContent=row.dataset.title;document.getElementById('room-artist').textContent=row.dataset.artist;document.getElementById('room-bar-title').textContent=row.dataset.title;const art=document.getElementById('room-art');if(art){art.style.visibility='visible';art.src='/api/music/thumb/album?'+new URLSearchParams({artist:row.dataset.artist,album:row.dataset.album});}status('Selected for preview · no audio stream');}
 rows.forEach((row,index)=>row.addEventListener('click',()=>select(index)));
 document.getElementById('room-next').addEventListener('click',()=>select(selected+1));document.getElementById('room-previous').addEventListener('click',()=>select(selected-1));document.getElementById('room-play').addEventListener('click',()=>status('Playback layout previewed. Audio streaming is planned for 1.0.'));
 document.querySelectorAll('[data-room-feedback]').forEach(button=>button.addEventListener('click',()=>status(button.dataset.roomFeedback+' No changes made.')));
 document.querySelectorAll('[data-room-tab]').forEach(button=>button.addEventListener('click',()=>{document.querySelectorAll('[data-room-tab]').forEach(item=>item.setAttribute('aria-pressed',String(item===button)));document.getElementById('room-queue').hidden=button.dataset.roomTab!=='queue';document.getElementById('room-context').hidden=button.dataset.roomTab!=='context';}));
})();
