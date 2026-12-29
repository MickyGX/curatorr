import test from 'node:test';
import assert from 'node:assert/strict';
import ejs from 'ejs';
import {fileURLToPath} from 'node:url';
const file=fileURLToPath(new URL('../views/partials/nav-categories.ejs',import.meta.url));
test('every B navigation destination exposes a valid current-page token',async()=>{
 for(const page of ['overview','report','discover','history','playlists','library','settings']){
  const html=await ejs.renderFile(file,{uiNext:true,navActivePage:page,role:'admin',actualRole:'admin'}),active=html.match(/<a\b[^>]*class="[^"]*\bactive\b[^"]*"[^>]*>/g)||[];
  assert.equal(active.length,1,page);assert(active[0].includes('aria-current="page"'),page);assert(!active[0].includes('&#34;'),page);
 }
});
test('Classic navigation keeps its destinations and valid active-page semantics',async()=>{
 for(const page of ['overview','artists','tracks','blend','admin-users','missing-tracks','lidarr-requests']){
  const html=await ejs.renderFile(file,{uiNext:false,navActivePage:page,role:'admin',actualRole:'admin'}),active=html.match(/<a\b[^>]*class="[^"]*\bactive\b[^"]*"[^>]*>/g)||[];
  assert.equal(active.length,1,page);assert(active[0].includes('aria-current="page"'),page);
 }
});
