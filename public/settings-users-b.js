import {initUsersOverview} from './users-overview-b.js';
const page=document.querySelector('.dash-content--settings.settings-b'),panel=page?.querySelector('.settings-tab-panel[data-tab="users"]');
if(panel){
 const content=panel.querySelector('.settings-users'),overview=panel.querySelector('#settings-users-overview'),cards=[...content.querySelectorAll(':scope>.settings-card')];
 if(overview&&cards.length>=2){
  const allowed=overview.dataset.usersOverview==='allowed',nav=document.createElement('nav');nav.className='settings-detail-tabs';nav.dataset.category='people';nav.dataset.custom='true';nav.setAttribute('role','tablist');nav.setAttribute('aria-label','Users sections');page.querySelector('.settings-detail-nav').append(nav);
  const access=document.createElement('section');access.className='settings-users-access-group';cards[1].before(access);access.append(...cards.slice(1));
  const panes=new Map();if(allowed)panes.set('overview',overview);panes.set('local',cards[0]);panes.set('access',access);
  const labels={overview:'Overview',local:'Local accounts',access:'Media server access'};let current=allowed?'overview':'local',loaded=false,pending=false;
  const add=(parent,tag,value)=>{const el=document.createElement(tag);el.textContent=value;parent.append(el);return el;};
  async function load(){if(loaded||pending||!allowed)return;pending=true;overview.setAttribute('aria-busy','true');
   try{const response=await fetch('/settings/users/overview',{headers:{Accept:'text/html'}});if(!response.ok)throw Error(response.status===403?'Only administrators can view listener activity.':'Listener activity could not be loaded.');const doc=new DOMParser().parseFromString(await response.text(),'text/html'),root=doc.querySelector('#users-overview-content');if(!root)throw Error('Refresh the page to sign in again.');overview.replaceChildren(root);initUsersOverview(root);loaded=true;}
   catch(error){overview.replaceChildren();const note=add(overview,'p',error.message);note.setAttribute('role','alert');const retry=add(overview,'button','Try again');retry.type='button';retry.className='btn';retry.addEventListener('click',load);}
   finally{pending=false;overview.removeAttribute('aria-busy');}
  }
  function choose(key,{remember=true}={}){current=panes.has(key)?key:allowed?'overview':'local';for(const [name,el]of panes)el.hidden=name!==current;for(const button of nav.children){const active=button.dataset.section===current;button.setAttribute('aria-selected',String(active));button.tabIndex=active?0:-1;}if(panel.classList.contains('is-active')&&current==='overview')load();if(remember&&panel.classList.contains('is-active')){const url=new URL(location.href);url.searchParams.set('tab','users');url.searchParams.set('section',current);history.replaceState(null,'',url.pathname+url.search);}}
  for(const [key,el]of panes){el.id=el.id||'settings-users-'+key;el.setAttribute('role','tabpanel');const button=add(nav,'button',labels[key]);button.type='button';button.dataset.section=key;button.id='settings-users-tab-'+key;button.setAttribute('role','tab');button.setAttribute('aria-controls',el.id);el.setAttribute('aria-labelledby',button.id);button.addEventListener('click',()=>choose(key));}
  nav.addEventListener('keydown',event=>{if(!['ArrowLeft','ArrowRight','Home','End'].includes(event.key))return;const buttons=[...nav.children],index=buttons.indexOf(document.activeElement);if(index<0)return;event.preventDefault();const next=event.key==='Home'?0:event.key==='End'?buttons.length-1:(index+(event.key==='ArrowRight'?1:-1)+buttons.length)%buttons.length;buttons[next].click();buttons[next].focus();});
  function sync(){nav.hidden=!panel.classList.contains('is-active');if(!nav.hidden&&current==='overview')load();}
  new MutationObserver(sync).observe(panel,{attributes:true,attributeFilter:['class']});
  const localTitle=cards[0].querySelector('.settings-card-title'),localHelp=cards[0].querySelector('.settings-card-sub');if(localTitle)localTitle.textContent='Local Curatorr accounts';if(localHelp)localHelp.textContent='These accounts sign in to Curatorr. They do not connect a music listener or import a listening profile.';
  const accessHelp=cards[1].querySelector('.settings-card-sub');if(accessHelp)accessHelp.textContent='Fetch music accounts from the connected server and assign their Curatorr access roles. Listening and playlists stay with each music account.';
  choose(new URLSearchParams(location.search).get('section')||current,{remember:false});sync();
 }
}
