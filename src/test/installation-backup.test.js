import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {Readable} from 'node:stream';
import {gzipSync,gunzipSync} from 'node:zlib';
import {spawnSync} from 'node:child_process';
import express from 'express';
import request from 'supertest';
import {initDb} from '../db.js';
import {createInstallationBackup} from '../services/installation-backup.js';
import {registerInstallationBackup} from '../routes/api-installation-backup.js';
function fixture(options={}){
 const root=fs.mkdtempSync(path.join(os.tmpdir(),'curatorr-installation-')),dataDir=path.join(root,'data'),iconsDir=path.join(root,'icons'),configPath=path.join(root,'config','config.json'),dbPath=path.join(dataDir,'curatorr.db');
 for(const p of [dataDir,iconsDir,path.dirname(configPath)])fs.mkdirSync(p,{recursive:true});
 fs.writeFileSync(configPath,JSON.stringify({wizard:{completed:true},mediaServer:{type:'plex'},users:[{username:'Administrator',passwordHash:'private-test-value'}],general:{serverName:'Before'}}));
 fs.writeFileSync(path.join(iconsDir,'cover.webp'),'original artwork');fs.writeFileSync(path.join(dataDir,'admins.json'),'["Administrator"]');
 const db=initDb(dbPath);db.exec("INSERT INTO master_tracks(rating_key,track_title,artist_name) VALUES('123','A track','An artist')");
 const settings={dataDir,iconsDir,configPath,dbPath,appVersion:'0.1.123',initDb,...options},service=createInstallationBackup(settings);
 return {root,dataDir,iconsDir,configPath,dbPath,db,settings,service,cleanup(){if(db.open)db.close();fs.rmSync(root,{recursive:true,force:true});}};
}
test('full snapshot includes WAL data, artwork, configuration and account files; staged restore and recovery backup round-trip',async()=>{
 const f=fixture();try{
  const b=await f.service.create();assert(b.files>=4);const archive=fs.readFileSync(f.service.download(b.id));const lines=gunzipSync(archive).toString().trim().split('\n').map(JSON.parse);assert.equal(lines[0].format,'curatorr-installation');assert(lines[0].files.every(x=>!/-wal$|-shm$|installation-backups/.test(x.path)));
  f.db.exec("UPDATE master_tracks SET track_title='Changed'");fs.writeFileSync(path.join(f.iconsDir,'cover.webp'),'changed artwork');const config=JSON.parse(fs.readFileSync(f.configPath));config.general.serverName='After';fs.writeFileSync(f.configPath,JSON.stringify(config));fs.writeFileSync(path.join(f.dataDir,'new-file.txt'),'new');
  const inspected=await f.service.inspect(Readable.from([archive]),'Administrator');assert.equal(inspected.source,'plex');await assert.rejects(f.service.stage(inspected.id,'Administrator','yes'),/Type RESTORE/);await f.service.stage(inspected.id,'Administrator','RESTORE');assert.equal(f.db.prepare('select track_title from master_tracks').get().track_title,'Changed','staging does not mutate open DB');f.db.close();await f.service.applyPending();
  const restored=initDb(f.dbPath);assert.equal(restored.prepare('select track_title from master_tracks').get().track_title,'A track');restored.close();assert.equal(fs.readFileSync(path.join(f.iconsDir,'cover.webp'),'utf8'),'original artwork');assert.equal(JSON.parse(fs.readFileSync(f.configPath)).general.serverName,'Before');assert(!fs.existsSync(path.join(f.dataDir,'new-file.txt')));assert.equal(f.service.status().state,'complete');assert(fs.existsSync(path.join(f.dataDir,'.installation-backups','session-generation')));
  const pre=f.service.list().find(x=>x.label==='before-restore');assert(pre);const undo=await f.service.inspect(fs.createReadStream(f.service.download(pre.id)),'Administrator');await f.service.stage(undo.id,'Administrator','RESTORE');await f.service.applyPending();const previous=initDb(f.dbPath);assert.equal(previous.prepare('select track_title from master_tracks').get().track_title,'Changed');previous.close();assert.equal(fs.readFileSync(path.join(f.dataDir,'new-file.txt'),'utf8'),'new');
 }finally{f.cleanup();}
});
test('damaged, truncated, traversing, duplicate and oversize archives never alter existing data',async()=>{
 const f=fixture();try{const b=await f.service.create(),raw=fs.readFileSync(f.service.download(b.id)),rows=gunzipSync(raw).toString().trim().split('\n').map(JSON.parse);
  const variants=[raw.subarray(0,raw.length-12),Buffer.from('not a backup')];
  for(const change of [r=>r[0].files[0].sha256='0'.repeat(64),r=>r[0].files[0].path='data/../../outside',r=>r[0].files.push({...r[0].files[0]}),r=>r[0].files[0].size=5*1024**3,r=>r[0].version=999]){const clone=structuredClone(rows);change(clone);variants.push(gzipSync(clone.map(JSON.stringify).join('\n')+'\n'));}
  for(const data of variants)await assert.rejects(f.service.inspect(Readable.from([data]),'Administrator'));
  assert.equal(f.db.prepare('select track_title from master_tracks').get().track_title,'A track');assert.equal(f.service.status().state,'idle');
 }finally{f.cleanup();}
});
test('compatibility rejects another source, future tables, executable schema and expired/cross-account inspection',async()=>{
 let clock=0;const f=fixture({now:()=>clock});try{const b=await f.service.create(),archive=fs.readFileSync(f.service.download(b.id));const inspect=await f.service.inspect(Readable.from([archive]),'Administrator');await assert.rejects(f.service.stage(inspect.id,'Other admin','RESTORE'),/expired/);clock=31*60*1000;await assert.rejects(f.service.stage(inspect.id,'Administrator','RESTORE'),/expired/);
  const c=JSON.parse(fs.readFileSync(f.configPath));c.mediaServer.type='emby';fs.writeFileSync(f.configPath,JSON.stringify(c));await assert.rejects(f.service.inspect(Readable.from([archive]),'Administrator'),/same configured/);c.mediaServer.type='plex';fs.writeFileSync(f.configPath,JSON.stringify(c));
  f.db.exec('CREATE TABLE future_feature(value TEXT)');await assert.rejects(f.service.create(),/schema/);f.db.exec('DROP TABLE future_feature');f.db.exec('CREATE TRIGGER unsafe AFTER INSERT ON master_tracks BEGIN DELETE FROM user_preferences; END');await assert.rejects(f.service.create(),/executable/);
 }finally{f.cleanup();}
});
test('failed multi-folder replacement rolls back old database/config/artwork and retains the recovery backup',async()=>{
 const f=fixture();try{const b=await f.service.create();f.db.exec("UPDATE master_tracks SET track_title='Keep me'");f.db.close();fs.writeFileSync(path.join(f.iconsDir,'cover.webp'),'keep artwork');let step=0;const s=createInstallationBackup({...f.settings,commitHook:()=>{if(++step===2)throw Error('simulated file system interruption');}}),v=await s.inspect(fs.createReadStream(s.download(b.id)),'Administrator');await s.stage(v.id,'Administrator','RESTORE');await assert.rejects(s.applyPending(),/simulated/);assert.equal(fs.readFileSync(path.join(f.iconsDir,'cover.webp'),'utf8'),'keep artwork');const db=initDb(f.dbPath);assert.equal(db.prepare('select track_title from master_tracks').get().track_title,'Keep me');db.close();assert(s.list().some(b=>b.label==='before-restore'));await createInstallationBackup(f.settings).applyPending();assert.equal(s.status().state,'failed');
 }finally{f.cleanup();}
});
test('running jobs block backup operations and Docker restart is requested only after a staged restore response',async()=>{
 let calls=0,restarts=0,busy=true;const app=express();app.use(express.json());app.use((req,_res,next)=>{req.session={user:{username:'Admin'}};next();});registerInstallationBackup(app,{requireActualAdmin:(_req,_res,next)=>next(),isBusy:()=>busy,autoRestart:true,restart:()=>restarts++,service:()=>({create:async()=>{calls++;return{};},stage:async()=>{calls++;return{state:'pending'};}})});
 assert.equal((await request(app).post('/api/installation-backups/create').send({})).status,409);assert.equal(calls,0);busy=false;const response=await request(app).post('/api/installation-backups/restore').send({inspectionId:'fake',confirmation:'RESTORE'});assert.equal(response.status,202);assert.equal(response.body.autoRestart,true);assert.equal(restarts,0);await new Promise(resolve=>setTimeout(resolve,1350));assert.equal(restarts,1);
});
test('unsafe overlapping roots and databases outside the managed data folder are rejected',()=>{
 const f=fixture();try{assert.throws(()=>createInstallationBackup({...f.settings,iconsDir:path.join(f.dataDir,'icons')}),/non-overlapping/);assert.throws(()=>createInstallationBackup({...f.settings,dbPath:path.join(f.root,'outside.db')}),/non-overlapping/);assert.equal(f.db.prepare('select count(*) n from master_tracks').get().n,1);}finally{f.cleanup();}
});
test('installation endpoints deny non-admin and impersonated users before consuming uploads; explicit confirmation and restart are required',async()=>{
 let calls=0,restarts=0;const app=express();app.use(express.json());app.use((req,_res,next)=>{req.session={user:{username:'Administrator'},previewUserId:req.get('preview')?'other':null};next();});
 registerInstallationBackup(app,{requireActualAdmin:(req,res,next)=>req.get('admin')==='1'?next():res.sendStatus(403),autoRestart:false,restart:()=>restarts++,service:()=>({list:()=>[],status:()=>({state:'idle'}),inspect:async()=>{calls++;return{id:'123'};},stage:async()=>{calls++;return{state:'pending'};}})});
 assert.equal((await request(app).post('/api/installation-backups/inspect').send('secret')).status,403);assert.equal((await request(app).post('/api/installation-backups/inspect').set('admin','1').set('preview','1').send('secret')).status,403);assert.equal(calls,0);
 assert.equal((await request(app).post('/api/installation-backups/inspect').set('admin','1').send('wrong type')).status,415);const status=await request(app).get('/api/installation-backups').set('admin','1');assert.equal(status.body.autoRestart,false);assert.equal(restarts,0);
});

test('empty payload records, excessive record overhead and Windows-unsafe names are rejected without retained uploads',async()=>{
 const f=fixture();try{
  const backup=await f.service.create(),rows=gunzipSync(fs.readFileSync(f.service.download(backup.id))).toString().trim().split('\n').map(JSON.parse);
  const variants=[];
  const empty=structuredClone(rows);empty.splice(2,0,{data:''});variants.push(empty);
  const padding=structuredClone(rows);for(const row of padding)if(row.data)row.padding=' '.repeat(7*1024**2);variants.push(padding);
  for(const name of ['data/a?b','data/con.txt','data/a:b','data/a\\b','data/a.']){const copy=structuredClone(rows);copy[0].files[0].path=name;variants.push(copy);}
  for(const variant of variants)await assert.rejects(f.service.inspect(Readable.from([gzipSync(variant.map(JSON.stringify).join('\n')+'\n')]),'Administrator'));
  assert.equal(f.db.prepare('SELECT track_title FROM master_tracks').get().track_title,'A track');
  assert(!fs.readdirSync(path.join(f.dataDir,'.installation-backups')).some(name=>name.startsWith('restore-')));
 }finally{f.cleanup();}
});

test('expired inspections are reclaimed while saved and pre-restore backups remain available',async()=>{
 let clock=Date.now();const f=fixture({now:()=>clock});try{
  const backup=await f.service.create(),archive=fs.readFileSync(f.service.download(backup.id));
  await f.service.inspect(Readable.from([archive]),'Administrator');clock+=31*60*1000;
  const next=await f.service.inspect(Readable.from([archive]),'Administrator');
  const folders=fs.readdirSync(path.join(f.dataDir,'.installation-backups')).filter(name=>name.startsWith('restore-'));
  assert.equal(folders.length,1);assert.equal(f.service.list().length,1);assert(fs.existsSync(f.service.download(backup.id)));
  await f.service.stage(next.id,'Administrator','RESTORE');
  await assert.rejects(f.service.create(),/in progress/);
  await assert.rejects(f.service.inspect(Readable.from([archive]),'Administrator'),/in progress/);
 }finally{f.cleanup();}
});

test('abrupt process exits during individual file moves recover the whole previous installation on startup',async()=>{
 for(const stop of [1,2,4,6,8,'applied']){
  const f=fixture();try{
   const backup=await f.service.create();f.db.exec("UPDATE master_tracks SET track_title='Keep after interruption'");f.db.close();
   const liveConfig=JSON.parse(fs.readFileSync(f.configPath));liveConfig.general.serverName='Keep this configuration';fs.writeFileSync(f.configPath,JSON.stringify(liveConfig));
   fs.writeFileSync(path.join(f.dataDir,'current-only.txt'),'Keep this file');fs.unlinkSync(path.join(f.iconsDir,'cover.webp'));fs.writeFileSync(path.join(f.iconsDir,'current.webp'),'Keep this artwork');
   const inspected=await f.service.inspect(fs.createReadStream(f.service.download(backup.id)),'Administrator');await f.service.stage(inspected.id,'Administrator','RESTORE');
   const settings={dataDir:f.dataDir,iconsDir:f.iconsDir,configPath:f.configPath,dbPath:f.dbPath,appVersion:'0.1.123'};
   const child=spawnSync(process.execPath,['--input-type=module','-e',`
    import fs from 'node:fs';
    import {initDb} from ${JSON.stringify(new URL('../db.js',import.meta.url).href)};
    import {createInstallationBackup} from ${JSON.stringify(new URL('../services/installation-backup.js',import.meta.url).href)};
    const original=fs.renameSync;let moves=0;
    fs.renameSync=(from,to)=>{original(from,to);if(${JSON.stringify(stop)}==='applied'){if(to.endsWith('journal.json')&&JSON.parse(fs.readFileSync(to)).state==='applied')process.exit(73);}else if(String(from).includes('.curatorr-restore-new-')||String(to).includes('.curatorr-restore-old-')){if(++moves===${JSON.stringify(stop)})process.exit(73);}};
    await createInstallationBackup({...${JSON.stringify(settings)},initDb}).applyPending();
   `],{encoding:'utf8',timeout:15000});
   assert.equal(child.status,73,child.stderr||'The intended interruption was not reached');
   const recovered=createInstallationBackup(f.settings);await recovered.applyPending();
   const db=initDb(f.dbPath);assert.equal(db.pragma('integrity_check',{simple:true}),'ok');assert.equal(db.prepare('SELECT track_title FROM master_tracks').get().track_title,stop==='applied'?'A track':'Keep after interruption');db.close();
   assert.equal(JSON.parse(fs.readFileSync(f.configPath)).general.serverName,stop==='applied'?'Before':'Keep this configuration');
   assert.equal(fs.existsSync(path.join(f.dataDir,'current-only.txt')),stop!=='applied');
   assert.equal(fs.existsSync(path.join(f.iconsDir,'current.webp')),stop!=='applied');assert.equal(fs.existsSync(path.join(f.iconsDir,'cover.webp')),stop==='applied');
   assert.equal(recovered.status().state,stop==='applied'?'complete':'failed');assert(recovered.list().some(b=>b.label==='before-restore'));assert(!recovered.hasPending());
   if(stop==='applied')assert(fs.existsSync(path.join(f.dataDir,'.installation-backups','session-generation')));
  }finally{f.cleanup();}
 }
});
