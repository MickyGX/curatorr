(() => {
 const page=document.querySelector('.settings-b');if(!page)return;
 const text=(parent,tag,value,cls)=>{const e=document.createElement(tag);e.textContent=value;if(cls)e.className=cls;parent.append(e);return e;};
 function fields(parent){let run=[];const flush=()=>{if(!run.length)return;const grid=document.createElement('div');grid.className='form-grid';run[0].before(grid);grid.append(...run);run=[];};for(const child of [...parent.children]){if(child.matches('label.field'))run.push(child);else flush();}flush();}
 function styleCards(){
  for(const card of page.querySelectorAll('.settings-card')){card.classList.add('settings-panel');fields(card);for(const form of card.querySelectorAll(':scope>form'))fields(form);}
  page.querySelectorAll('.plex-settings-fields,.playlist-feature-grid').forEach(e=>e.classList.add('form-grid'));
  page.querySelectorAll('.plex-settings-note').forEach(e=>e.classList.add('notice'));
  page.querySelectorAll('.primary-button').forEach(e=>e.classList.add('btn','primary'));page.querySelectorAll('.ghost-button,.danger-button').forEach(e=>e.classList.add('btn'));
  page.querySelectorAll('.settings-card-actions--full,#themeDefaultForm,#profileThemeSaveForm').forEach(e=>e.classList.add('form-actions'));
  for(const form of page.querySelectorAll('.settings-tab-panel form')){
    // Keep service controls inside their permission fieldset and owning form.
    for(const container of [form,...form.querySelectorAll(':scope>fieldset')]){
      const footers=[...container.querySelectorAll(':scope>.settings-card-actions--full')];
      if(form.id==='jobsSettingsForm'){for(const footer of footers)footer.classList.add('settings-job-save');continue;}
      const cards=[...container.querySelectorAll('.settings-card')].filter(card=>card.closest('form')===form&&!card.closest('details')&&(card.closest('fieldset')||form)===container);
      const last=cards.at(-1);if(last)for(const footer of footers)last.append(footer);
    }
  }
 }
 function appearance(){
  const root=document.documentElement;
  for(const card of [...page.querySelectorAll('.settings-card')].filter(card=>card.querySelector('.theme-preset-card'))){
   const title=card.querySelector('.settings-card-title'),help=card.querySelector('.settings-card-sub');if(title)title.textContent='Appearance';if(help)help.textContent='Light or dark, with a restrained accent. Buttons and reading surfaces stay neutral.';
   const grid=document.createElement('div');grid.className='form-grid b-appearance-simple';
   const modeField=document.createElement('label');modeField.className='field';text(modeField,'span','Colour mode');const mode=document.createElement('select');mode.setAttribute('aria-label','Colour mode');for(const [value,label]of [['night','Dark'],['day','Light']]){const option=document.createElement('option');option.value=value;option.textContent=label;mode.append(option);}mode.value=root.dataset.theme||'night';mode.addEventListener('change',()=>{if(root.dataset.theme!==mode.value)document.querySelector('.theme-toggle')?.click();});modeField.append(mode);text(modeField,'small','Applies immediately in this browser.');grid.append(modeField);
   const accent=document.createElement('div');accent.className='field';text(accent,'span','Accent colour');const swatches=document.createElement('div');swatches.className='b-accent-choices';swatches.setAttribute('role','group');swatches.setAttribute('aria-label','Accent colour');
   for(const [key,label,colour]of [['curatorr','Violet','#b5a1ff'],['pulsarr','Teal','#8bcfc7'],['sonarr','Blue','#9bbcff'],['plex','Amber','#e5bc7a']]){const original=card.querySelector('[data-brand-theme="'+key+'"]');if(!original)continue;original.classList.add('b-accent-choice');original.style.setProperty('--ui-swatch',colour);original.setAttribute('aria-label',label+' accent');original.querySelector('.theme-preset-name').textContent=label;swatches.append(original);}
   accent.append(swatches);text(accent,'small','Highlights and focus states, without recolouring every button.');grid.append(accent);
   // Keep the original preference control and its persistence/save handlers.
   const scrollbars=card.querySelector('#themeHideScrollbars,#profileThemeHideScrollbars')?.closest('label');
   if(scrollbars){scrollbars.classList.add('b-scrollbar-choice');scrollbars.querySelector('small').textContent='Hide rails across the site. Scrolling still works with touch, wheel and keyboard.';grid.append(scrollbars);}
   for(const old of [...card.querySelectorAll('.theme-presets,.theme-options')])old.remove();
   if(help)help.after(grid);else title.after(grid);
   const sync=()=>{mode.value=root.dataset.theme||'night';for(const button of swatches.children)button.setAttribute('aria-pressed',String(button.dataset.brandTheme===(root.dataset.brandTheme||'curatorr')));};new MutationObserver(sync).observe(root,{attributes:true,attributeFilter:['data-theme','data-brand-theme']});sync();
  }
 }
 const intro=page.querySelector('.next-intro');if(intro){intro.classList.add('page-heading');intro.querySelector('.next-eyebrow')?.classList.add('eyebrow');intro.querySelector('.next-intro-art')?.remove();}
 if(page.classList.contains('settings-b-profile')){
   const role=page.querySelector('.settings-role-pill--profile');if(role?.textContent.trim().toLowerCase()==='admin'){const icon=role.querySelector('img');if(icon)icon.src='/icons/next/admin.svg';}
   if(intro){intro.querySelector('h1').textContent='Your account settings';intro.querySelector('.eyebrow').textContent='Signed-in account · '+(document.querySelector('.user-meta .username')?.textContent.trim()||'Your account');intro.querySelector('p').textContent='Your account, music preferences and personal connections.';}
   const nav=page.querySelector('.b-profile-sections');if(nav){nav.classList.add('tabs');for(const b of nav.children){b.classList.remove('btn','btn-ghost');const sync=()=>b.classList.toggle('active',b.getAttribute('aria-pressed')==='true');new MutationObserver(sync).observe(b,{attributes:true,attributeFilter:['aria-pressed']});sync();}}
   appearance();styleCards();return;
 }
 const context=JSON.parse(document.getElementById('settings-b-context')?.textContent||'{}');
 const nav=page.querySelector('.b-settings-categories');if(!nav)return;nav.classList.add('settings-cards');
 const categories=[['server','Server','Identity and analysis',['general']],['connections','Connections','Services and library',[context.source,'tautulli','music-assistant','lidarr']],['curation','Curation','Playlist defaults',['smart-playlist','discovery']],['people','Users','Listening, accounts and permissions',['users']],['jobs','Jobs','Schedules and background tasks',['jobs']],['activity','Activity','Logs and app details',['logs','about']],['appearance','Appearance','Light, dark and accents',['appearance']]];
 const choices=[...nav.children],tabs=[...page.querySelectorAll('.settings-tab-btn')];
 choices.forEach((choice,i)=>{const category=categories.find(c=>c[1]===choice.querySelector('strong')?.textContent.trim())||categories[i];choice.classList.add('settings-choice');choice.replaceChildren();const icon=document.createElement('img');icon.src='/icons/next/'+(category[0]==='people'?'admin':category[0]==='jobs'?'jobs':category[0]==='activity'?'history':'settings')+'.svg';icon.alt='';choice.append(icon);text(choice,'h3',category[1]);text(choice,'p',category[2]);});
 const general=page.querySelector('.settings-tab-panel[data-tab="general"] .settings-form'),identity=general?.querySelector('.settings-card');
 if(identity){
   const help=identity.querySelector('.settings-card-sub');if(help)help.textContent='How this Curatorr instance is named.';
   identity.querySelector('.settings-card-title').textContent='Server identity';
   const advanced=document.createElement('details');advanced.className='settings-b-extra';text(advanced,'summary','URLs, playback and account access');identity.after(advanced);
   const advancedPanel=document.createElement('div');advancedPanel.className='settings-panel settings-b-extra-panel';advanced.append(advancedPanel);
   let afterFields=false;for(const child of [...identity.children]){if(child.matches('label.field')){if(child.querySelector('input[name="serverName"],input[readonly]'))continue;afterFields=true;advancedPanel.append(child);}else if(afterFields)advancedPanel.append(child);}
   const sourceField=identity.querySelector('input[readonly]')?.closest('label');if(sourceField){const small=document.createElement('small');small.textContent='Each instance uses one primary source. Another source needs a separate instance and data folders.';sourceField.append(small);}
   const note=page.querySelector('.b-settings-note');if(note){note.classList.add('notice');note.hidden=false;note.replaceChildren();text(note,'strong','Server connection ≠ listener sign-in');note.append(document.createElement('br'),'The saved source connection reads the library. Signing in with your music account identifies the listener and owns their personal playlists.');identity.append(note);}
   const footer=general.querySelector(':scope>.settings-card-actions');if(footer){footer.classList.add('form-actions');text(footer,'span','Changes apply when saved','settings-save-state');identity.append(footer);}
   if(context.library){const snapshot=document.createElement('section');snapshot.className='settings-panel b-library-snapshot';text(snapshot,'h2','Library snapshot');text(snapshot,'p','The library indexed by this Curatorr instance.');const metrics=document.createElement('div');metrics.className='detail-grid';for(const [name,value]of [['Tracks',context.library.tracks],['Artist names',context.library.artists]]){const metric=document.createElement('div');text(metric,'span',name,'eyebrow');text(metric,'strong',context.library.pending?'—':Number(value||0).toLocaleString());metrics.append(metric);}snapshot.append(metrics);const link=text(snapshot,'a','Explore all tracks','btn');link.href='/tracks';identity.after(snapshot);}
 }
 const services=page.querySelector('.b-connections-overview');if(services){services.classList.add('settings-panel');services.replaceChildren();text(services,'h2','Connected services');text(services,'p','Saved connections for this instance. Choose a service to manage its settings.');for(const service of context.services||[]){const original=tabs.find(b=>b.dataset.tab===service.tab);if(!original)continue;const row=document.createElement('div');row.className='connection';text(row,'span',service.name.slice(0,2),'service-icon');const copy=document.createElement('div');copy.className='identity';text(copy,'strong',service.name);text(copy,'small',service.purpose);row.append(copy);text(row,'span',service.configured?'Configured':'Not configured','status '+(service.configured?'decent':''));const details=text(row,'button','Details','btn small');details.type='button';details.setAttribute('aria-label','Manage '+service.name);details.addEventListener('click',()=>original.click());services.append(row);}text(services,'div','Configured means settings have been saved. It does not mean a live connection check passed.','notice');}
 // Preserve less-used settings in their original forms, behind named disclosures.
 for(const panel of page.querySelectorAll('.settings-tab-panel')){
   const cards=[...panel.querySelectorAll('.settings-card')];
   cards.forEach((card,index)=>{const title=(card.querySelector('.settings-card-title')?.textContent||'').replace(/\s+/g,' ').trim().replace(/\s+(Enabled|Disabled)$/,'');if(title==='App URLs'||panel.dataset.tab==='smart-playlist'&&index>0){const details=document.createElement('details');details.className='settings-b-extra';text(details,'summary',title==='App URLs'?'App URLs and callbacks':title);card.before(details);details.append(card);if(title==='App URLs'){const form=details.closest('form'),footer=form?.querySelector(':scope>.settings-card-actions');if(footer)footer.before(details);else form?.append(details);}}});
 }
 // Keep secondary playlist-default forms and their save buttons together.
 for(const form of page.querySelectorAll('.settings-tab-panel[data-tab="smart-playlist"] form[action]')){
  const action=form.getAttribute('action');if(action==='/settings/smart-playlist')continue;
  const labels={'/settings/smart-playlist-types':'Managed playlist defaults','/settings/playlist-imports':'Imported playlist defaults','/settings/playlist-watch-folder':'Playlist watch folder'};
  if(!labels[action])continue;const details=document.createElement('details');details.className='settings-b-extra settings-b-form-group';text(details,'summary',labels[action]);form.before(details);details.append(form);
 }
 // Service URLs are essential connection fields, not advanced app callbacks.
 for(const panel of page.querySelectorAll('.settings-tab-panel')){
   const cards=[...panel.querySelectorAll('.settings-card')],urlCard=cards.find(c=>c.querySelector('.settings-card-title')?.textContent.trim()==='App URLs'),access=cards.find(c=>c!==urlCard&&!c.closest('details'));
   if(!urlCard||!access)continue;const addresses=[...urlCard.querySelectorAll(':scope>label.field')];if(!addresses.length)continue;const grid=document.createElement('div');grid.className='form-grid b-service-address';grid.append(...addresses);const help=access.querySelector('.settings-card-sub');if(help)help.after(grid);else access.append(grid);if(!urlCard.querySelector('input[name],select[name],textarea[name]'))(urlCard.closest('details')||urlCard).remove();
 }
 appearance();styleCards();if(identity)fields(identity);if(general)fields(general.querySelector('.settings-b-extra-panel'));
 // Activity uses the same flat, readable panels as the music pages.
 const jobs=page.querySelector('.settings-tab-panel[data-tab="jobs"]'),jobsForm=jobs?.querySelector('#jobsSettingsForm');
 if(jobsForm){
   const heading=jobs.querySelector('.settings-card'),toolbar=jobsForm.querySelector('.settings-job-toolbar');
   if(heading&&toolbar){jobsForm.prepend(heading);const actions=toolbar.querySelector('.settings-job-toolbar-actions'),help=toolbar.querySelector('.settings-card-sub');if(actions)heading.append(actions);if(help){const details=document.createElement('details');details.className='settings-job-run-help';text(details,'summary','What does Run all do?');details.append(help);heading.append(details);}toolbar.remove();}
   for(const row of jobsForm.querySelectorAll('.settings-job-row')){const controls=row.querySelector('.settings-job-row-controls');if(!controls)continue;const backfill=controls.querySelector('label:has([data-job-backfill-days])'),backfillButton=controls.querySelector('.settings-job-backfill-btn');if(backfill&&backfillButton){const extra=document.createElement('div');extra.className='settings-job-row-extra settings-job-backfill';extra.append(backfill,backfillButton);row.append(extra);}}
 }
 const retention=page.querySelector('form[action="/settings/logs"]');
 if(retention){const row=retention.querySelector('.settings-log-row'),button=row?.querySelector('button[type="submit"]');if(row&&button){row.classList.add('form-grid');const footer=document.createElement('div');footer.className='settings-card-actions form-actions';footer.append(button);row.after(footer);}}
 const logList=page.querySelector('#settingsLogList');
 if(logList){
   const refineLogs=()=>{for(const row of logList.querySelectorAll('.log-row:not([data-b-log])')){row.dataset.bLog='true';const level=row.classList.contains('log-row--error')?'Error':row.classList.contains('log-row--warn')?'Warn':'Info';text(row,'span',level,'b-log-level b-log-level--'+level.toLowerCase());const meta=row.querySelector('.log-meta');if(meta){const details=document.createElement('details');details.className='b-log-details';text(details,'summary','Details');meta.before(details);details.append(meta);}}};
   new MutationObserver(refineLogs).observe(logList,{childList:true});refineLogs();
 }
 const appFilter=page.querySelector('#settingsLogApp'),levelFilter=page.querySelector('#settingsLogLevel');appFilter?.setAttribute('aria-label','Filter activity by app');levelFilter?.setAttribute('aria-label','Filter activity by level');
 const about=page.querySelector('.settings-tab-panel[data-tab="about"]');
 if(about){const releaseList=about.querySelector('.settings-release-list'),card=releaseList?.closest('.settings-card');if(card){const details=document.createElement('details');details.className='settings-b-extra';text(details,'summary','Release history');card.before(details);details.append(card);}}

 const detailNav=document.createElement('div');detailNav.className='settings-detail-nav';nav.after(detailNav);
 const navGroups=new Map(),serverSections=new Map();let serverSection='general';
 const generalFooter=general?.querySelector('.settings-card-actions.form-actions');
 if(general&&identity){
   const snapshot=general.querySelector('.b-library-snapshot'),urls=general.querySelector('.settings-b-extra'),analysis=general.querySelector('.b-settings-advanced');
   const parts=[['general','General',[identity]],['snapshot','Library snapshot',snapshot?[snapshot]:[]],['urls','URLs & access',urls?[...urls.children].filter(e=>e.tagName!=='SUMMARY'):[]],['analysis','Analysis',analysis?[...analysis.children].filter(e=>e.tagName!=='SUMMARY'):[]]];
   const backup=general.querySelector('#installationBackup');if(backup)parts.push(['backups','Backup & restore',[backup]]);
   for(const [key,label,nodes]of parts){if(!nodes.length)continue;const section=document.createElement('section');section.className='b-server-section';section.id='settings-server-'+key;section.setAttribute('role','tabpanel');section.setAttribute('aria-label',label);section.append(...nodes);general.append(section);serverSections.set(key,{label,section});}
   urls?.remove();analysis?.remove();
   const urlPanel=serverSections.get('urls')?.section.querySelector('.settings-b-extra-panel');if(urlPanel){const heading=document.createElement('h2');heading.textContent='URLs, playback and account access';urlPanel.prepend(heading);}
 }
 let snapshotRequest = null;
 async function loadLibrarySnapshot() {
  const snapshot = general?.querySelector('.b-library-snapshot');
  if (!snapshot || !context.library?.pending || snapshotRequest) return;
  const status = snapshot.querySelector('p');
  snapshot.setAttribute('aria-busy', 'true');
  status.textContent = 'Loading library snapshot…';
  snapshotRequest = fetch('/settings/library-snapshot', { headers: { Accept: 'application/json' } });
  try {
   const response = await snapshotRequest;
   if (!response.ok) throw new Error('Snapshot unavailable');
   const counts = await response.json();
   if (![counts.tracks, counts.artists].every(value => Number.isSafeInteger(value) && value >= 0)) throw new Error('Invalid snapshot');
   const values = snapshot.querySelectorAll('.detail-grid strong');
   values[0].textContent = counts.tracks.toLocaleString();
   values[1].textContent = counts.artists.toLocaleString();
   context.library = counts;
   status.textContent = 'The library indexed by this Curatorr instance.';
  } catch {
   status.textContent = 'Library snapshot could not be loaded. Select this tab again to retry.';
  } finally {
   snapshotRequest = null;
   snapshot.removeAttribute('aria-busy');
  }
 }
 function selectServer(key){
   serverSection=serverSections.has(key)?key:'general';
   if (serverSection === 'snapshot') loadLibrarySnapshot();
   for(const [name,{section}]of serverSections)section.hidden=name!==serverSection;
   const selected=serverSections.get(serverSection)?.section;
   if(generalFooter){generalFooter.hidden=['snapshot','backups'].includes(serverSection);(selected?.querySelector('.settings-card,.settings-b-extra-panel')||identity).append(generalFooter);}
 }
 function makeTab(group,key,label,activate,controls){
   const button=text(group,'button',label);button.type='button';button.dataset.section=key;button.id='settings-detail-'+group.dataset.category+'-'+key;button.setAttribute('role','tab');button.setAttribute('aria-controls',controls);button.addEventListener('click',()=>{activate();sync();});return button;
 }
 for(const category of categories){
   const available=tabs.filter(b=>category[3].includes(b.dataset.tab));
   if(category[0]!=='server'&&category[0]!=='connections'&&available.length<2)continue;
   const group=document.createElement('nav');group.className='settings-detail-tabs';group.dataset.category=category[0];group.setAttribute('role','tablist');group.setAttribute('aria-label',category[1]+' sections');detailNav.append(group);navGroups.set(category[0],group);
   if(category[0]==='server')for(const [key,{label,section}]of serverSections)makeTab(group,key,label,()=>selectServer(key),section.id);
   else{
     if(category[0]==='connections'&&services){services.id='settings-connections-overview';makeTab(group,'overview','All services',()=>choices.find(b=>b.querySelector('h3')?.textContent==='Connections')?.click(),services.id);}
     for(const original of available)makeTab(group,original.dataset.tab,original.textContent.trim(),()=>original.click(),'settings-panel-'+original.dataset.tab);
   }
   group.addEventListener('keydown',event=>{if(!['ArrowLeft','ArrowRight','Home','End'].includes(event.key))return;const options=[...group.querySelectorAll('button')],index=options.indexOf(document.activeElement);if(index<0)return;event.preventDefault();const next=event.key==='Home'?0:event.key==='End'?options.length-1:(index+(event.key==='ArrowRight'?1:-1)+options.length)%options.length;options[next].focus();options[next].click();});
 }
 selectServer(new URLSearchParams(location.search).get('section')||'general');
 function sync(){
   choices.forEach(choice=>choice.classList.toggle('active',choice.getAttribute('aria-pressed')==='true'));
   const active=tabs.find(b=>b.classList.contains('is-active')),category=categories.find(c=>c[3].includes(active?.dataset.tab));
   for(const [key,group]of navGroups){if(group.dataset.custom==='true')continue;group.hidden=key!==category?.[0];const selected=key==='server'?serverSection:key==='connections'&&!services?.hidden?'overview':active?.dataset.tab;for(const button of group.children){const chosen=button.dataset.section===selected;button.setAttribute('aria-selected',String(chosen));button.tabIndex=chosen?0:-1;}}
 }
 const observer=new MutationObserver(sync);for(const choice of choices)observer.observe(choice,{attributes:true,attributeFilter:['aria-pressed']});for(const tab of tabs)observer.observe(tab,{attributes:true,attributeFilter:['class']});if(services)observer.observe(services,{attributes:true,attributeFilter:['hidden']});sync();
 general?.addEventListener('invalid',event=>{for(const [key,{section}]of serverSections)if(section.contains(event.target)){selectServer(key);sync();break;}},true);

 page.addEventListener('invalid',event=>{let node=event.target.parentElement;while(node&&node!==page){if(node.tagName==='DETAILS')node.open=true;node=node.parentElement;}},true);
 page.addEventListener('input',event=>{const form=event.target.closest('form');form?.querySelectorAll('.settings-save-state').forEach(e=>e.textContent='Unsaved changes');});
})();
