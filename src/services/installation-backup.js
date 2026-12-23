import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import {Readable,Transform} from 'node:stream';
import {pipeline} from 'node:stream/promises';
import {createGzip,createGunzip} from 'node:zlib';
import Database from 'better-sqlite3';
import {ensureMaTables} from './music-assistant/identity.js';

const FORMAT='curatorr-installation',VERSION=1,MAX_FILES=10000,MAX_BYTES=4*1024**3,MAX_ARCHIVE=512*1024**2,MAX_LINE=8*1024**2;
const fail=message=>Object.assign(new Error(message),{status:400});
const hash=file=>new Promise((resolve,reject)=>{const h=crypto.createHash('sha256'),s=fs.createReadStream(file);s.on('data',b=>h.update(b));s.on('error',reject);s.on('end',()=>resolve(h.digest('hex')));});
const atomic=(file,value)=>{fs.writeFileSync(file+'.tmp',JSON.stringify(value),{mode:0o600});fs.renameSync(file+'.tmp',file);};
const read=file=>JSON.parse(fs.readFileSync(file,'utf8'));
const safeName=name=>typeof name==='string'&&name.length<=500&&!/[\\:<>"|?*\x00-\x1f]/.test(name)&&!name.startsWith('/')&&name.split('/').every(p=>p&&p!=='.'&&p!=='..'&&!p.endsWith('.')&&!p.endsWith(' ')&&!/^(con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\.|$)/i.test(p))&&/^(config|data|icons)\//.test(name)&&!name.split('/').some(p=>p==='.installation-backups'||p.startsWith('.curatorr-restore-'));
const sourceOf=c=>String(c?.mediaServer?.type||'plex').toLowerCase();
const walk=dir=>{const entries=[];if(!fs.existsSync(dir))return entries;for(const e of fs.readdirSync(dir,{withFileTypes:true})){if(e.name==='.installation-backups'||e.name.startsWith('.curatorr-restore-'))continue;const p=path.join(dir,e.name);if(e.isSymbolicLink())throw fail('Backup cannot follow symbolic links. Store required app data inside its configured folders.');if(e.isDirectory())entries.push(...walk(p));else if(e.isFile()&&!/-(wal|shm)$/.test(e.name)&&!e.name.endsWith('.tmp'))entries.push(p);else if(!e.isFile())throw fail('Unsupported file in app data.');}return entries;};
export function createInstallationBackup({dataDir,configPath,dbPath,iconsDir,appVersion,initDb,prepareSchema=()=>{},now=()=>Date.now(),commitHook=()=>{}}){
 const roots={config:path.resolve(path.dirname(configPath)),data:path.resolve(dataDir),icons:path.resolve(iconsDir)};
 const store=path.join(roots.data,'.installation-backups');
 const pending=path.join(store,'pending.json'),statusFile=path.join(store,'restore-status.json');
 const configName='config/'+path.basename(configPath),dbName='data/'+path.relative(roots.data,path.resolve(dbPath)).split(path.sep).join('/');
 const locations=Object.values(roots),within=(parent,child)=>{const relative=path.relative(parent,child);return relative===''||relative!=='..'&&!relative.startsWith('..'+path.sep)&&!path.isAbsolute(relative);};
 if(!safeName(configName)||!safeName(dbName)||locations.some(p=>p===path.parse(p).root)||locations.some((a,i)=>locations.some((b,j)=>i!==j&&within(a,b))))throw fail('Backup needs separate, non-overlapping config, data and artwork folders, with the database inside data.');
 fs.mkdirSync(store,{recursive:true,mode:0o700});
 const id=()=>crypto.randomUUID();
 const directory=prefix=>fs.mkdtempSync(path.join(store,prefix));
 const current=()=>fs.existsSync(configPath)?read(configPath):{};
 let busy=false;
 const exclusive=async fn=>{if(busy||fs.existsSync(pending))throw Object.assign(Error('Another backup or restore is in progress.'),{status:409});busy=true;try{return await fn();}finally{busy=false;}};
 // Uploads are temporary inspections. Keep recovery snapshots until the owner removes them.
 function discardExpiredInspections(){
  for(const e of fs.readdirSync(store,{withFileTypes:true})){
   if(!e.isDirectory()||!e.name.startsWith('restore-'))continue;
   const folder=path.join(store,e.name),file=path.join(folder,'inspection.json');
   let expires=fs.statSync(folder).mtimeMs+30*60*1000;
   if(fs.existsSync(file)){try{expires=read(file).expires;}catch{continue;}}
   if(Number.isFinite(expires)&&expires<now())fs.rmSync(folder,{recursive:true,force:true});
  }
 }
 function manifestCheck(m){
  if(m?.format!==FORMAT||m.version!==VERSION||!Array.isArray(m.files)||!m.files.length||m.files.length>MAX_FILES||typeof m.appVersion!=='string'||m.appVersion.length>100||typeof m.createdAt!=='string'||m.createdAt.length>40||!Number.isFinite(Date.parse(m.createdAt))||!['plex','jellyfin','emby','navidrome'].includes(m.source))throw fail('Not a supported Curatorr installation backup.');
  if(m.config!==configName||m.database!==dbName)throw fail('The backup uses a different configuration or database filename.');
  let total=0;const names=new Set();for(const f of m.files){if(!safeName(f.path)||names.has(f.path.toLowerCase())||!Number.isSafeInteger(f.size)||f.size<0||!/^[a-f0-9]{64}$/.test(f.sha256))throw fail('Invalid or duplicate backup file.');names.add(f.path.toLowerCase());total+=f.size;}
  if(total>MAX_BYTES||!names.has(configName.toLowerCase())||!names.has(dbName.toLowerCase()))throw fail('Backup is too large or missing essential files.');
  return total;
 }
 async function validate(folder,m){
  manifestCheck(m);
  for(const f of m.files){const p=path.join(folder,...f.path.split('/')),s=fs.lstatSync(p);if(!s.isFile()||s.size!==f.size||await hash(p)!==f.sha256)throw fail('Backup verification failed. No existing data was changed.');}
  let config;try{config=read(path.join(folder,configName));}catch{throw fail('The backup configuration is invalid.');}
  if(sourceOf(config)!==m.source||config.users!==undefined&&!Array.isArray(config.users))throw fail('The backup source or account configuration is invalid.');
  const live=current();if(live.wizard?.completed&&sourceOf(live)!==m.source)throw fail('Restore requires the same configured music source. Use a separate instance for another source.');
  const version=s=>String(s).replace(/^v/,'').match(/^(\d+)\.(\d+)\.(\d+)/)?.slice(1).map(Number),from=version(m.appVersion),to=version(appVersion);
  if(from&&to){for(let i=0;i<3;i++){if(from[i]>to[i])throw fail('This backup needs a newer Curatorr version.');if(from[i]<to[i])break;}}
  const db=new Database(path.join(folder,dbName),{readonly:true,fileMustExist:true});
  try{
   if(db.prepare("SELECT 1 FROM sqlite_master WHERE type IN ('trigger','view') LIMIT 1").get())throw fail('Unexpected executable objects in the backup database.');
   for(const name of ['master_tracks','play_events','user_preferences'])if(!db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?").get(name))throw fail('The backup is missing required Curatorr tables.');
   if(db.pragma('integrity_check',{simple:true})!=='ok')throw fail('The backup database failed its integrity check.');
   const target=initDb(':memory:');ensureMaTables(target);prepareSchema(target);try{for(const {name}of db.prepare("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'").all()){
    const expected=target.prepare('SELECT name FROM sqlite_master WHERE type=\'table\' AND name=?').get(name);if(!expected)throw fail('This backup contains a database schema this version cannot restore.');
    const quote='"'+name.replaceAll('"','""')+'"',cols=target.prepare('PRAGMA table_info('+quote+')').all();for(const col of db.prepare('PRAGMA table_info('+quote+')').all())if(!cols.some(c=>c.name===col.name&&c.type===col.type&&c.pk===col.pk))throw fail('The backup database needs a different Curatorr version.');
   }}finally{target.close();}
  }finally{db.close();}
  // Rehearse this version's migrations on a disposable database, never on the upload.
  const test=path.join(folder,'validation.db');try{fs.copyFileSync(path.join(folder,dbName),test);const migrated=initDb(test);try{prepareSchema(migrated);if(migrated.pragma('integrity_check',{simple:true})!=='ok')throw fail('The backup cannot be upgraded by this version.');}finally{migrated.close();}}finally{for(const suffix of ['', '-wal','-shm'])fs.rmSync(test+suffix,{force:true});}
  return {version:m.appVersion,createdAt:m.createdAt,source:m.source,files:m.files.length,bytes:m.files.reduce((n,f)=>n+f.size,0)};
 }
 async function snapshot(label='manual'){
  const folder=directory('snapshot-'),files=[];let archive,success=false;try{
   for(const [zone,root]of Object.entries(roots))for(const p of walk(root)){
    const relative=zone+'/'+path.relative(root,p).split(path.sep).join('/');if(!safeName(relative))throw fail('An app data filename cannot be backed up safely.');
    const dest=path.join(folder,...relative.split('/'));fs.mkdirSync(path.dirname(dest),{recursive:true,mode:0o700});
    if(p===path.resolve(dbPath)||p.endsWith('.db')){const db=new Database(p,{readonly:true,fileMustExist:true});try{await db.backup(dest);}finally{db.close();}}
    else{const before=fs.statSync(p);fs.copyFileSync(p,dest);const after=fs.statSync(p);if(before.size!==after.size||before.mtimeMs!==after.mtimeMs)throw fail('App files changed during backup. Please retry after current jobs finish.');}
    fs.chmodSync(dest,0o600);const size=fs.statSync(dest).size;files.push({path:relative,size,sha256:await hash(dest)});
    if(files.length>MAX_FILES||files.reduce((n,f)=>n+f.size,0)>MAX_BYTES)throw fail('Installation exceeds the backup size limit.');
   }
   const manifest={format:FORMAT,version:VERSION,appVersion,source:sourceOf(read(path.join(folder,configName))),createdAt:new Date(now()).toISOString(),config:configName,database:dbName,files};manifestCheck(manifest);
   const key=id();archive=path.join(store,key+'.curatorr-backup.gz');
   async function* records(){yield JSON.stringify(manifest)+'\n';for(const f of files){yield JSON.stringify({file:f.path})+'\n';for await(const b of fs.createReadStream(path.join(folder,...f.path.split('/')),{highWaterMark:64*1024}))yield JSON.stringify({data:b.toString('base64')})+'\n';yield '{"endFile":true}\n';}yield '{"complete":true}\n';}
   let archiveBytes=0;
   const archiveLimit=new Transform({transform(chunk,_encoding,done){archiveBytes+=chunk.length;done(archiveBytes>MAX_ARCHIVE?fail('The compressed backup exceeds 512 MB. No incomplete backup was saved.'):null,chunk);}});
   await pipeline(Readable.from(records()),createGzip(),archiveLimit,fs.createWriteStream(archive,{flags:'wx',mode:0o600}));
   const info={id:key,label,...await validate(folder,manifest),size:fs.statSync(archive).size};atomic(path.join(store,key+'.json'),info);success=true;return info;
  }finally{fs.rmSync(folder,{recursive:true,force:true});if(archive&&!success)fs.rmSync(archive,{force:true});}
 }
 async function inspect(input,actor){return exclusive(async()=>{
  discardExpiredInspections();
  const folder=directory('restore-');let manifest,active=null,written=0,index=0,complete=false,carry=Buffer.alloc(0),stream,source,limit;
  let expanded=0,expandedLimit=MAX_LINE+64*1024;
  try{
   const gunzip=createGunzip();let compressed=0;limit=new Transform({transform(b,_e,cb){compressed+=b.length;cb(compressed>MAX_ARCHIVE?fail('Backup upload exceeds 512 MB.'):null,b);}});
   source=Readable.from(input);stream=source.pipe(limit).pipe(gunzip);source.on('error',e=>gunzip.destroy(e));limit.on('error',e=>gunzip.destroy(e));
   async function line(b){let row;try{row=JSON.parse(b.toString('utf8'));}catch{throw fail('The backup is incomplete or invalid.');}
    if(!manifest){manifest=row;const bytes=manifestCheck(manifest),disk=fs.statfsSync(store);expandedLimit=MAX_LINE+MAX_FILES*1024+Math.ceil(bytes*1.5);if(bytes*2+64*1024**2>disk.bavail*disk.bsize)throw fail('Not enough free space to inspect and safely restore this backup.');return;}
    if(complete)throw fail('Unexpected data after the end of the backup.');
    if(row.file!==undefined){if(active||row.file!==manifest.files[index]?.path)throw fail('Backup file order is invalid.');const f=manifest.files[index],p=path.join(folder,...f.path.split('/'));fs.mkdirSync(path.dirname(p),{recursive:true,mode:0o700});active={fd:fs.openSync(p,'wx',0o600),hash:crypto.createHash('sha256'),expected:f};written=0;}
    else if(row.data!==undefined){if(!active||typeof row.data!=='string'||!row.data.length||row.data.length>100000||!/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/.test(row.data))throw fail('Invalid backup content.');const b=Buffer.from(row.data,'base64');written+=b.length;if(written>active.expected.size)throw fail('Backup expands beyond its declared size.');fs.writeSync(active.fd,b);active.hash.update(b);}
    else if(row.endFile===true){if(!active||written!==active.expected.size||active.hash.digest('hex')!==active.expected.sha256)throw fail('A backup file is damaged or incomplete.');fs.closeSync(active.fd);active=null;index++;}
    else if(row.complete===true){if(active||index!==manifest.files.length)throw fail('The backup is incomplete.');complete=true;}
    else throw fail('Unknown backup record.');
   }
   for await(const chunk of stream){expanded+=chunk.length;if(expanded>expandedLimit)throw fail('Backup record overhead exceeds its declared size.');carry=Buffer.concat([carry,chunk]);let n;while((n=carry.indexOf(10))!==-1){if(n>MAX_LINE)throw fail('Backup record is too large.');await line(carry.subarray(0,n));carry=carry.subarray(n+1);}if(carry.length>MAX_LINE)throw fail('Backup record is too large.');}
   if(!complete||carry.length)throw fail('The backup is truncated.');const info=await validate(folder,manifest),key=id();atomic(path.join(folder,'inspection.json'),{id:key,actor,manifest,expires:now()+30*60*1000,folder});return {id:key,...info};
  }catch(error){source?.unpipe(limit);source?.destroy();limit?.destroy();stream?.destroy();if(active)fs.closeSync(active.fd);fs.rmSync(folder,{recursive:true,force:true});throw Object.assign(Error(error.status?error.message:'The backup could not be verified. No existing data was changed.'),{status:400});}
 });}
 function inspection(key,actor){if(!/^[a-f0-9-]{36}$/.test(key))throw fail('Inspect a backup first.');for(const e of fs.readdirSync(store)){if(!e.startsWith('restore-'))continue;const p=path.join(store,e,'inspection.json');if(!fs.existsSync(p))continue;const item=read(p);if(item.id===key){if(item.actor!==actor||item.expires<now())throw fail('This restore inspection expired. Upload and inspect the backup again.');return item;}}throw fail('Inspect a backup first.');}
 async function stage(key,actor,confirmation){return exclusive(async()=>{if(confirmation!=='RESTORE')throw fail('Type RESTORE to confirm replacement of this installation.');const item=inspection(key,actor);await validate(item.folder,item.manifest);atomic(pending,{...item,state:'pending'});atomic(statusFile,{state:'pending',message:'Restore will apply during the next application restart.'});return {state:'pending'};});}
 function rollback(journal){for(const item of [...journal.zones].reverse()){
  for(const name of item.newNames)if(!item.oldNames.includes(name)&&!fs.existsSync(path.join(item.fresh,name)))fs.rmSync(path.join(item.root,name),{recursive:true,force:true});
  for(const name of item.oldNames)if(fs.existsSync(path.join(item.old,name))){fs.rmSync(path.join(item.root,name),{recursive:true,force:true});fs.renameSync(path.join(item.old,name),path.join(item.root,name));}
 }}
 async function applyPending(){
  const journalPath=path.join(store,'journal.json');if(fs.existsSync(journalPath)){const j=read(journalPath);if(j.state!=='applied')rollback(j);else fs.writeFileSync(path.join(store,'session-generation'),id(),{mode:0o600});fs.renameSync(journalPath,path.join(store,'recovered-'+id()+'.json'));fs.rmSync(pending,{force:true});if(j.state!=='applied')atomic(statusFile,{state:'failed',message:'Interrupted restore was rolled back to the previous installation.'});else atomic(statusFile,{state:'complete',previous:j.previous,message:'Restore completed. Sign in using an account from the restored backup.'});return;}
  if(!fs.existsSync(pending))return;
  const item=read(pending);let journal;try{
   await validate(item.folder,item.manifest);const previous=await snapshot('before-restore');
   journal={state:'preparing',previous:previous.id,zones:[]};const token=id();
   for(const [zone,root]of Object.entries(roots)){fs.mkdirSync(root,{recursive:true});const fresh=path.join(root,'.curatorr-restore-new-'+token),old=path.join(root,'.curatorr-restore-old-'+token);fs.mkdirSync(fresh,{mode:0o700});fs.mkdirSync(old,{mode:0o700});const z={root,fresh,old,oldNames:fs.readdirSync(root).filter(n=>n!=='.installation-backups'&&!n.startsWith('.curatorr-restore-')),newNames:[]};journal.zones.push(z);const src=path.join(item.folder,zone);if(fs.existsSync(src))fs.cpSync(src,fresh,{recursive:true});z.newNames=fs.readdirSync(fresh);}
   journal.state='committing';atomic(journalPath,journal);
   for(const z of journal.zones){for(const n of z.oldNames)fs.renameSync(path.join(z.root,n),path.join(z.old,n));for(const n of z.newNames)fs.renameSync(path.join(z.fresh,n),path.join(z.root,n));commitHook(z.root);}
   journal.state='applied';atomic(journalPath,journal);fs.writeFileSync(path.join(store,'session-generation'),id(),{mode:0o600});fs.rmSync(pending,{force:true});atomic(statusFile,{state:'complete',previous:previous.id,message:'Restore completed. Sign in using an account from the restored backup.'});fs.renameSync(journalPath,path.join(store,'applied-'+id()+'.json'));
  }catch(error){if(journal?.state==='committing')rollback(journal);if(journal?.state==='preparing')for(const z of journal.zones){fs.rmSync(z.fresh,{recursive:true,force:true});fs.rmSync(z.old,{recursive:true,force:true});}fs.rmSync(pending,{force:true});atomic(statusFile,{state:'failed',message:'Restore failed. The previous installation was kept.'});throw error;}
 }
 return {create:()=>exclusive(()=>snapshot()),inspect,stage,applyPending,hasPending:()=>fs.existsSync(pending),status:()=>fs.existsSync(statusFile)?read(statusFile):{state:'idle'},list:()=>fs.readdirSync(store).filter(n=>/^[a-f0-9-]{36}\.json$/.test(n)).map(n=>read(path.join(store,n))).sort((a,b)=>b.createdAt.localeCompare(a.createdAt)),download:key=>{if(!/^[a-f0-9-]{36}$/.test(key)||!fs.existsSync(path.join(store,key+'.json')))throw fail('Backup not found.');return path.join(store,key+'.curatorr-backup.gz');}};
}
