import test from 'node:test';
import assert from 'node:assert/strict';
import ejs from 'ejs';
import {fileURLToPath} from 'node:url';
const file=fileURLToPath(new URL('../views/partials/settings-b-context.ejs',import.meta.url));
test('B settings overview exposes saved service state and library counts without connection secrets',async()=>{
 const secret='never-render-this-credential';const html=await ejs.renderFile(file,{mediaServerType:'plex',config:{plex:{token:secret},tautulli:{apiKey:secret},musicAssistant:{tokenSet:true},lidarr:{apiKeySet:true}},uiLibrarySnapshot:{tracks:12,artists:3},jsonForScript:JSON.stringify});
 assert(!html.includes(secret));const data=JSON.parse(html.match(/<script[^>]*>([\s\S]*?)<\/script>/)[1]);assert.deepEqual(data.library,{tracks:12,artists:3});assert.equal(data.services.length,4);assert(data.services.every(s=>s.configured));assert(data.services.every(s=>!('token'in s)&&!('apiKey'in s)));
});
test('B source overview supports Navidrome and accurately labels unconfigured services',async()=>{
 const html=await ejs.renderFile(file,{mediaServerType:'navidrome',config:{navidrome:{username:'listener'}},uiLibrarySnapshot:null,jsonForScript:JSON.stringify});const data=JSON.parse(html.match(/<script[^>]*>([\s\S]*?)<\/script>/)[1]);assert.equal(data.source,'navidrome');assert.equal(data.services[0].name,'Navidrome');assert.equal(data.services[0].configured,true);assert.equal(data.services.length,3);assert.equal(data.services[1].configured,false);
});
