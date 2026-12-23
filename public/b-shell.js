import { releaseNotice } from './release-notice.js';
if(document.body.classList.contains('ui-next')){
 const nav=document.querySelector('.dash-nav'),menu=document.querySelector('.user-menu'),avatar=document.querySelector('.dash-user'),sidebar=document.querySelector('.dash-sidebar');
 if(nav&&menu&&avatar&&sidebar){
  const routes=['/overview','/report','/discover','/history','/playlists','/library','/listening-room'];
  const links=[...nav.querySelectorAll('a.nav-item')],settings=links.find(a=>['/settings','/user-settings'].includes(a.getAttribute('href')));
  const ordered=routes.map(route=>links.find(a=>a.getAttribute('href')===route)).filter(Boolean);if(settings)ordered.push(settings);
  const extras=links.filter(a=>!ordered.includes(a));
  if(extras.length){const more=document.createElement('details');more.className='b-more-pages';const summary=document.createElement('summary');summary.textContent='More pages';more.append(summary);for(const link of extras){link.className='user-menu-item';link.querySelector('.nav-label')?.classList.replace('nav-label','user-menu-text');const icon=link.querySelector('.nav-icon');if(icon){icon.classList.replace('nav-icon','user-menu-icon');}more.append(link);}menu.append(more);}
  for(const link of ordered){nav.append(link);const path=link.getAttribute('href');const key=path.includes('settings')?'settings':path==='/library'?'tracks':path==='/listening-room'?'player':path.slice(1);const icon=link.querySelector('img');if(icon)icon.src='/icons/next/'+key+'.svg';}
  // Keep the selected page visible when the Fold changes width; only this strip scrolls.
  const active=nav.querySelector('[aria-current="page"]');const reveal=()=>{if(!active)return;const a=active.getBoundingClientRect(),n=nav.getBoundingClientRect();if(a.left<n.left||a.right>n.right)nav.scrollLeft+=a.left-n.left-(nav.clientWidth-a.width)/2;};
  requestAnimationFrame(reveal);if(typeof ResizeObserver!=='undefined'){const observer=new ResizeObserver(reveal);observer.observe(nav);window.addEventListener('pagehide',()=>observer.disconnect(),{once:true});}
  const theme=menu.querySelector('.theme-toggle');if(theme){theme.classList.add('user-menu-item','user-menu-item--button');theme.querySelector('img')?.classList.add('user-menu-icon');const label=document.createElement('span');label.className='user-menu-text';theme.append(label);const sync=()=>{label.textContent=theme.getAttribute('aria-label')||'Switch colour mode';};new MutationObserver(sync).observe(theme,{attributes:true,attributeFilter:['aria-label']});sync();menu.prepend(theme);}
  const bell=document.createElement('button');bell.className='b-notifications';bell.type='button';bell.setAttribute('aria-label','Release notifications');bell.setAttribute('aria-expanded','false');bell.setAttribute('aria-controls','b-release-notifications');
  const icon=document.createElement('img');icon.src='/icons/next/bell.svg';icon.alt='';bell.append(icon);
  const panel=document.createElement('section');panel.id='b-release-notifications';panel.className='b-notification-panel';panel.hidden=true;panel.setAttribute('aria-label','Release notifications');
  const host=document.createElement('div');host.className='b-notification-host';host.append(bell,panel);avatar.before(host);
  let notice={state:'unknown'},pending=false;
  function render(){panel.replaceChildren();const title=document.createElement('h2');title.textContent='Releases';panel.append(title);const message=document.createElement('p');message.textContent=pending?'Checking for releases…':notice.state==='available'?'Curatorr '+notice.latest+' is available.':notice.state==='current'?'You’re up to date.':'Release information is currently unavailable.';panel.append(message);bell.classList.toggle('has-update',notice.state==='available');bell.setAttribute('aria-label',notice.state==='available'?'Release notifications: '+notice.latest+' available':'Release notifications');if(notice.state==='available'){const link=document.createElement('a');link.className='btn btn-ghost';link.href=notice.href;link.target='_blank';link.rel='noopener noreferrer';link.textContent='View release notes';panel.append(link);}if(notice.current){const current=document.createElement('small');current.textContent='Installed '+notice.current;panel.append(current);}}
  async function refresh(){if(pending)return;pending=true;render();try{const response=await fetch('/api/version',{headers:{Accept:'application/json'}});if(!response.ok)throw Error('Version check failed');notice=releaseNotice(await response.json());}catch{notice={state:'unknown'};}finally{pending=false;render();}}
  bell.addEventListener('click',()=>{panel.hidden=!panel.hidden;bell.setAttribute('aria-expanded',String(!panel.hidden));if(!panel.hidden)refresh();});
  document.addEventListener('click',event=>{if(!host.contains(event.target)){panel.hidden=true;bell.setAttribute('aria-expanded','false');}});
  host.addEventListener('keydown',event=>{if(event.key==='Escape'){event.preventDefault();panel.hidden=true;bell.setAttribute('aria-expanded','false');bell.focus();}});refresh();
 }
}
