import test from 'node:test';import assert from 'node:assert/strict';import {playerAccess} from '../services/player-access.js';
test('playback access explains local admin, own Plex listener, expired token, listener preview and other sources',()=>{
 const cfg={mediaServer:{type:'plex'}},own={user:{username:'alice',source:'plex'},plexServerToken:'own'};
 assert.equal(playerAccess(cfg,own).mode,'ready');
 assert.equal(playerAccess(cfg,{...own,plexServerToken:''}).mode,'sign-in');
 const admin=playerAccess(cfg,{user:{source:'local'}});assert.equal(admin.mode,'sign-in');assert.match(admin.message,/administrator/);assert.equal(admin.href,'/auth/plex');
 const preview=playerAccess(cfg,{...own,previewUserId:'bob'});assert.equal(preview.mode,'preview');assert.match(preview.message,/Leave listener preview/);assert.equal(preview.href,undefined);
 for(const type of ['jellyfin','emby','navidrome']){const value=playerAccess({mediaServer:{type}},own);assert.equal(value.mode,'unsupported');assert.equal(value.href,undefined);}
});
