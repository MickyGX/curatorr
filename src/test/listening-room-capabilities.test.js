import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import ejs from 'ejs';
const template=fs.readFileSync(new URL('../views/listening-room.ejs',import.meta.url),'utf8');
function render(type){return ejs.render(template,{config:{},roomSourceType:type,uiNext:true,csrfToken:'test',assetVersion:'test',include:()=>''});}
test('unsupported sources have an explicit Listening Room preview without interactive playback',()=>{
 for(const type of ['jellyfin','emby','navidrome']){const html=render(type);assert.match(html,/room-source-preview/);assert.match(html,/separate Plex-configured/);assert.match(html,/not included in this preview/);assert.doesNotMatch(html,/id="room-artwork"|id="room-play-all"|src="\/listening-room.js/);}
});
test('Plex retains its full Listening Room and player module',()=>{const html=render('plex');assert.match(html,/id="room-artwork"/);assert.match(html,/id="room-play-all"/);assert.match(html,/src="\/listening-room.js/);assert.doesNotMatch(html,/room-source-preview/);});
