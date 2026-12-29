/* Task-focused Settings sections. Existing fields, forms and handlers stay intact. */
(() => {
 const page=document.querySelector('.dash-content--settings.settings-b');if(!page)return;
 const panel=key=>page.querySelector('.settings-tab-panel[data-tab="'+key+'"]');
 const original=key=>page.querySelector('.settings-tab-btn[data-tab="'+key+'"]');
 const add=(parent,tag,content,cls)=>{const e=document.createElement(tag);if(content)e.textContent=content;if(cls)e.className=cls;parent.append(e);return e;};
 const navRoot=page.querySelector('.settings-detail-nav');if(!navRoot)return;
 const tabGroups=[];
 function tabBar(key,label,existing){const nav=existing||add(navRoot,'nav','','settings-detail-tabs');nav.replaceChildren();nav.dataset.custom='true';nav.dataset.category=key;nav.setAttribute('role','tablist');nav.setAttribute('aria-label',label);tabGroups.push(nav);return nav;}
 function tab(nav,key,label,controls,choose){const b=add(nav,'button',label);b.type='button';b.dataset.section=key;b.id='settings-task-'+nav.dataset.category+'-'+key;b.setAttribute('role','tab');b.setAttribute('aria-controls',controls);document.getElementById(controls)?.setAttribute('aria-labelledby',b.id);b.addEventListener('click',()=>choose(key));return b;}
 function selected(nav,key){for(const b of nav.children){const active=b.dataset.section===key;b.setAttribute('aria-selected',String(active));b.tabIndex=active?0:-1;}}
 function mark(e,key){e.dataset.settingsPane=key;e.id=e.id||'settings-task-panel-'+key;e.setAttribute('role','tabpanel');return e;}
 function unwrap(details){details.replaceWith(...[...details.children].filter(e=>e.tagName!=='SUMMARY'));}

 // Jobs is a top-level destination. Each group has a single readable page.
 const jobs=panel('jobs'),jobsForm=jobs?.querySelector('#jobsSettingsForm');let chooseJob=()=>{};
 if(jobsForm){
  const nav=tabBar('jobs','Job groups'),views=new Map(),heading=jobsForm.querySelector('.settings-card'),footer=jobsForm.querySelector('.settings-job-save');
  if(footer){const save=footer.querySelector('button[type=submit]');if(save)save.textContent='Save schedules';add(footer,'span','Applies to all job groups.','settings-smart-helper');}
  const sequenceStatus=jobsForm.querySelector('#jobsSequenceStatus');if(sequenceStatus){sequenceStatus.classList.add('settings-job-feedback');jobsForm.prepend(sequenceStatus);}
  if(heading){mark(heading,'jobs-overview');views.set('overview',heading);const list=add(heading,'div','','settings-job-overview');for(const group of [...jobsForm.querySelectorAll('.settings-job-group')]){
    const key=group.dataset.jobGroup,label=group.querySelector('.settings-job-group-title')?.textContent.trim()||key;
    const section=document.createElement('section');section.className=group.className+' settings-panel';section.dataset.jobGroup=key;mark(section,'jobs-'+key);
    const summary=group.querySelector(':scope>summary'),head=add(section,'div','','settings-job-group-summary');if(summary)head.append(...summary.childNodes);const oldTitle=head.querySelector('.settings-job-group-title');if(oldTitle){const title=document.createElement('h2');title.className=oldTitle.className;title.textContent=oldTitle.textContent;oldTitle.replaceWith(title);}for(const child of [...group.childNodes])if(child!==summary)section.append(child);group.replaceWith(section);views.set(key,section);
    const row=add(list,'div','','connection'),copy=add(row,'div','','identity');add(copy,'strong',label);add(copy,'small',section.querySelector('.settings-job-group-head .settings-card-sub')?.textContent.trim()||'Scheduled background tasks');const status=add(row,'span','','status');const button=add(row,'button','Manage','btn small');button.type='button';button.setAttribute('aria-label','Manage '+label+' jobs');button.addEventListener('click',()=>chooseJob(key));
    const update=()=>{const rows=[...section.querySelectorAll('.settings-job-row')],failed=rows.filter(r=>r.querySelector('.settings-job-status-badge--error')).length;status.textContent=rows.length+' jobs'+(failed?' · '+failed+' failed':'');};new MutationObserver(update).observe(section,{subtree:true,attributes:true,attributeFilter:['class']});update();
  }}
  const maintenance=jobsForm.querySelector('.settings-job-maint');if(maintenance){const tools=add(jobsForm,'section','','settings-card settings-panel');mark(tools,'jobs-tools');add(tools,'h2','Playlist account maintenance');add(tools,'p','Tools that change playlists in your media server. Review the explanation before running them.','settings-card-sub');tools.append(maintenance);views.set('tools',tools);}
  const labels={overview:'Overview',library:'Library','listening-history':'Listening history',metadata:'Metadata & analysis',discovery:'Discovery & Lidarr',playlists:'Playlists',tools:'Tools'};
  const keys=[...views.keys()];let current='overview';
  chooseJob=key=>{current=views.has(key)?key:'overview';for(const [k,e]of views)e.hidden=k!==current;if(footer){footer.hidden=current==='overview'||current==='tools';(views.get(current)||jobsForm).append(footer);}selected(nav,current);};
  for(const [key,e]of views)tab(nav,key,key==='overview'?'Overview':key==='tools'?'Tools':e.querySelector('.settings-job-group-title')?.textContent.trim()||labels[key]||key,e.id,chooseJob);
  chooseJob(new URLSearchParams(location.search).get('group')||'overview');
  jobsForm.addEventListener('invalid',event=>{const view=keys.find(key=>views.get(key).contains(event.target));if(view)chooseJob(view);},true);
 }

 // Curation separates listener defaults, scoring, generated types and imports.
 const curation=panel('smart-playlist'),curationNav=page.querySelector('.settings-detail-tabs[data-category="curation"]');let chooseCuration=()=>{};
 if(curation&&curationNav){
  for(const d of [...curation.querySelectorAll('details.settings-b-extra')].reverse())unwrap(d);
  const defaults=curation.querySelector('form[action="/settings/smart-playlist"]'),types=curation.querySelector('form[action="/settings/smart-playlist-types"]'),imports=curation.querySelector('form[action="/settings/playlist-imports"]'),watch=curation.querySelector('form[action="/settings/playlist-watch-folder"]');
  const basic=defaults?.querySelector('.settings-card'),advanced=basic?.querySelector('.b-settings-advanced'),basicFooter=defaults?.querySelector('.settings-card-actions');
  if(basicFooter){const save=basicFooter.querySelector('button[type=submit]');if(save)save.textContent='Save curation settings';add(basicFooter,'span','Saves Defaults and Listening rules together.','settings-smart-helper');}
  let rules;if(defaults&&advanced){rules=add(defaults,'section','','settings-card settings-panel');add(rules,'h2','Listening rules');add(rules,'p','How completed listens and skips affect artist scores, track tiers and automatic exclusions.','settings-card-sub');rules.append(...[...advanced.children].filter(e=>e.tagName!=='SUMMARY'));advanced.remove();}
  if(basic){basic.querySelector('.settings-card-title').textContent='Listener defaults';const help=basic.querySelector('.settings-card-sub');if(help)help.textContent='The starting preset for new listeners and the naming convention for generated playlists.';for(const note of basic.querySelectorAll('.settings-smart-helper,.settings-card-sub,small'))if(note.textContent.includes('Changing this updates the fields below'))note.textContent='Applied to new users during setup. Existing users keep their chosen preset. Changing this also fills in the Listening rules tab; review those values before saving.';}
  const typeCards=[...(types?.querySelectorAll('.settings-card')||[])],explanation=typeCards.shift(),typeFooter=types?.querySelector('.settings-card-actions');let currentType=0;
  if(types&&typeCards.length){
   const nav=add(types,'nav','','settings-detail-tabs settings-type-tabs');nav.dataset.category='playlist-types';nav.dataset.custom='true';nav.setAttribute('role','tablist');nav.setAttribute('aria-label','Generated playlist types');types.prepend(nav);tabGroups.push(nav);
   if(explanation){const details=document.createElement('details');details.className='settings-b-explanation';add(details,'summary','How these defaults are used');explanation.before(details);details.append(explanation);explanation.querySelector('.settings-card-title')?.remove();const copy=explanation.querySelector('.settings-card-sub');if(copy)copy.textContent='Daily Mix and Curatorr configure rotating mixes. Crescive and Curative define their starting positions. Listening rules control scoring and automatic exclusions. Imported and global playlists are configured separately.';}
   const names=['Daily Mix','Curatorr','Crescive','Curative'];
   const chooseType=index=>{currentType=Number(index);typeCards.forEach((card,i)=>card.hidden=i!==currentType);if(typeFooter)typeCards[currentType].append(typeFooter);selected(nav,String(currentType));};
   typeCards.forEach((card,i)=>{mark(card,'playlist-type-'+i);tab(nav,String(i),names[i]||'Playlist '+(i+1),card.id,chooseType);const title=card.querySelector('.settings-card-title');if(title){let named=false;for(const node of [...title.childNodes])if(node.nodeType===3){node.textContent=named?'':names[i]+' ';named=true;}}if(i>1){const sub=card.querySelector('.settings-card-sub');if(sub)sub.textContent='Starting position. '+sub.textContent;}const enabled=title?.querySelector('.settings-toggle');if(enabled)enabled.setAttribute('aria-label','Enable '+names[i]);});if(typeFooter)add(typeFooter,'span','Saves defaults for all four generated playlist types.','settings-smart-helper');chooseType(0);
   types.addEventListener('invalid',event=>{const index=typeCards.findIndex(c=>c.contains(event.target));if(index>=0){chooseCuration('types');chooseType(index);}},true);
  }
  const globals=add(curation.querySelector('.dash-panel'),'section','','settings-card settings-panel');mark(globals,'curation-globals');add(globals,'h2','Global playlists');add(globals,'p','Shared playlists for this instance. Use the playlist wizard to create and edit their rules.','settings-card-sub');const list=curation.querySelector('#gp-list');if(list)globals.append(list);const create=[...curation.querySelectorAll('a[href="/playlists?wizardTarget=global"]')].find(a=>!a.closest('.gp-builder-card'));if(create){const footer=create.closest('.settings-card-actions');if(footer)globals.append(footer);}const empty=globals.querySelector('#gp-empty');if(empty)empty.textContent='No global playlists yet. Create one with the playlist wizard.';
  const panes=new Map([['defaults',basic],['rules',rules],['types',types],['imports',imports],['watch',watch],['globals',globals]].filter(([,e])=>e));for(const [key,e]of panes)mark(e,'curation-'+key);
  const nav=tabBar('curation','Curation sections',curationNav);let current='defaults';
  chooseCuration=key=>{current=panes.has(key)||key==='discovery'?key:'defaults';original(current==='discovery'?'discovery':'smart-playlist')?.click();for(const [name,e]of panes)e.hidden=name!==current;if(defaults)defaults.hidden=!['defaults','rules'].includes(current);if(basicFooter&&['defaults','rules'].includes(current))panes.get(current).append(basicFooter);selected(nav,current);};
  const labels={defaults:'Defaults',rules:'Listening rules',types:'Playlist types',imports:'Imports',watch:'Watch folder',globals:'Global playlists',discovery:'Discovery'};
  for(const key of [...panes.keys(),'discovery'])tab(nav,key,labels[key],key==='discovery'?'settings-panel-discovery':panes.get(key).id,chooseCuration);
  const active=page.querySelector('.settings-tab-btn.is-active')?.dataset.tab;if(['smart-playlist','discovery'].includes(active))chooseCuration(active==='discovery'?'discovery':new URLSearchParams(location.search).get('section')||'defaults');else{for(const [name,e]of panes)e.hidden=name!=='defaults';if(defaults)defaults.hidden=false;selected(nav,current);}
  defaults?.addEventListener('invalid',event=>chooseCuration(rules?.contains(event.target)?'rules':'defaults'),true);
 }
 for(const nav of tabGroups)nav.addEventListener('keydown',event=>{if(!['ArrowLeft','ArrowRight','Home','End'].includes(event.key))return;event.stopImmediatePropagation();const buttons=[...nav.children],index=buttons.indexOf(document.activeElement);if(index<0)return;event.preventDefault();const at=event.key==='Home'?0:event.key==='End'?buttons.length-1:(index+(event.key==='ArrowRight'?1:-1)+buttons.length)%buttons.length;buttons[at].focus();buttons[at].click();},true);
 function sync(){const active=page.querySelector('.settings-tab-btn.is-active')?.dataset.tab;for(const nav of tabGroups){if(nav.dataset.category==='jobs')nav.hidden=active!=='jobs';else if(nav.dataset.category==='curation')nav.hidden=!['smart-playlist','discovery'].includes(active);}}
 const observer=new MutationObserver(sync);page.querySelectorAll('.settings-tab-btn').forEach(b=>observer.observe(b,{attributes:true,attributeFilter:['class']}));sync();
 const labelFilters=()=>{for(const row of page.querySelectorAll('.tf-rule-row')){const selects=row.querySelectorAll('select');selects[0]?.setAttribute('aria-label','Exclusion field');selects[1]?.setAttribute('aria-label','Exclusion comparison');row.querySelector('input:not([type=checkbox]),select.tf-val-select')?.setAttribute('aria-label','Exclusion value');row.querySelector('input[type=checkbox]')?.setAttribute('aria-label','Match case');row.querySelector('.tf-remove-btn')?.setAttribute('aria-label','Remove exclusion rule');}};
 for(const body of page.querySelectorAll('.tf-body'))new MutationObserver(labelFilters).observe(body,{childList:true,subtree:true});labelFilters();
})();
