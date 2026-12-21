import test from 'node:test';
import assert from 'node:assert/strict';
import {playlistGroup,playlistMatches,comparePlaylists} from '../../public/playlist-collection.js';
test('playlist scopes overlap for imports shared globally and missing tracks without losing title search',()=>{
 const imported={plTitle:'90s Pop Global',playlistType:'custom',playlistSourceType:'spotify-playlist',playlistAudience:'global',playlistMissingCount:'62'};
 assert.equal(playlistGroup(imported),'imported');for(const scope of ['all','imported','shared','attention'])assert(playlistMatches(imported,{scope,search:' POP '}));
 assert(!playlistMatches(imported,{scope:'generated'}));assert(!playlistMatches(imported,{search:'Rock'}));
 assert.equal(playlistGroup({playlistType:'personal'}),'generated');assert(playlistMatches({plTitle:'Mix',playlistMissingCount:'0'},{scope:'generated'}));assert(!playlistMatches({plTitle:'Mix',playlistMissingCount:'0'},{scope:'attention'}));
});
test('playlist sorting uses numeric track counts, stored dates and stable title ties in both views',()=>{
 const rows=[{plTitle:'Zulu',playlistTrackCount:'9',playlistUpdatedAt:'2'},{plTitle:'Alpha',playlistTrackCount:'100',playlistUpdatedAt:'1'},{plTitle:'Bravo',playlistTrackCount:'9',playlistUpdatedAt:'2'}];
 assert.deepEqual([...rows].sort((a,b)=>comparePlaylists(a,b,'tracks')).map(a=>a.plTitle),['Alpha','Bravo','Zulu']);
 assert.deepEqual([...rows].sort((a,b)=>comparePlaylists(a,b,'recent')).map(a=>a.plTitle),['Bravo','Zulu','Alpha']);
 assert.deepEqual([...rows].sort((a,b)=>comparePlaylists(a,b,'title')).map(a=>a.plTitle),['Alpha','Bravo','Zulu']);
});
