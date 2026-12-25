import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import ejs from 'ejs';
import {createJobService} from '../services/jobs.js';
test('all EJS screens compile with the retained classic and new UI branches',()=>{
 const root=fileURLToPath(new URL('../views/',import.meta.url));
 function visit(dir){for(const entry of fs.readdirSync(dir,{withFileTypes:true})){const file=path.join(dir,entry.name);if(entry.isDirectory())visit(file);else if(file.endsWith('.ejs')){const source=fs.readFileSync(file,'utf8');assert.doesNotThrow(()=>ejs.compile(source,{filename:file}),file);if(source.includes('<body'))assert.match(source,/<body[^\n]*locals\.uiNext/,file+' must support UI selection');}}}
 visit(root);
});
test('trial background-job gate blocks startup and rescheduling timers',()=>{
 const previous=process.env.CURATORR_BACKGROUND_JOBS;process.env.CURATORR_BACKGROUND_JOBS='false';const original=globalThis.setInterval;let calls=0;globalThis.setInterval=()=>{calls++;return{unref(){}};};
 try{const service=createJobService({db:{prepare(){throw Error('Scheduling should not query the database');}},loadConfig(){throw Error('Scheduling should be disabled');}}, {smartPlaylistSync:async()=>{}});service.startAll({catchUp:true});service.reschedule('smartPlaylistSync',1,true);assert.equal(calls,0);}
 finally{globalThis.setInterval=original;if(previous===undefined)delete process.env.CURATORR_BACKGROUND_JOBS;else process.env.CURATORR_BACKGROUND_JOBS=previous;}
});

test('literal new UI icon references resolve to bundled assets',()=>{
 const repo=fileURLToPath(new URL('../../',import.meta.url));
 const inspect=dir=>{for(const entry of fs.readdirSync(dir,{withFileTypes:true})){const file=path.join(dir,entry.name);if(entry.isDirectory())inspect(file);else if(/\.(ejs|js)$/.test(file)){for(const match of fs.readFileSync(file,'utf8').matchAll(/\/icons\/next\/[a-z-]+\.svg/g))assert(fs.existsSync(path.join(repo,'public',match[0])),file+' references missing '+match[0]);}}};
 inspect(path.join(repo,'src/views'));inspect(path.join(repo,'public'));
});
