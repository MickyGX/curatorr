import test from 'node:test';
import assert from 'node:assert/strict';
import { initDb } from '../db.js';
import { buildListeningEditorial } from '../services/listening-editorial.js';
test('Overview recent events and playlist summary respect separate listener and owner identities',()=>{
 const db=initDb(':memory:'),now=Date.UTC(2026,11,21);
 try{
 const play=db.prepare('INSERT INTO play_events(user_plex_id,plex_rating_key,track_title,artist_name,started_at) VALUES (?,?,?,?,?)');
 for(let i=0;i<8;i++)play.run('listener',String(i),'Track '+i,'Artist',now-i*1000);
 play.run('listener','future','Future','Artist',now+1000);play.run('other','private','Other listener','Other',now);
 const playlist=db.prepare('INSERT INTO user_generated_playlists(user_plex_id,playlist_key,playlist_title,last_synced_at,active) VALUES (?,?,?,?,?)');
 for(let i=0;i<5;i++)playlist.run('owner','mix'+i,'Mix '+i,i,1);playlist.run('other','private','Private mix',100,1);playlist.run('owner','disabled','Disabled mix',101,0);
 const data=buildListeningEditorial(db,'listener',now,{overview:true,playlistOwner:'owner'});
 assert.deepEqual(data.recent.map(t=>t.title),['Track 0','Track 1','Track 2','Track 3','Track 4','Track 5']);
 assert.deepEqual(data.playlists.map(p=>p.title),['Mix 4','Mix 3','Mix 2','Mix 1']);
 }finally{db.close();}
});

test('Overview artwork candidates preserve rankings, listener scope and original recent list',()=>{
 const db=initDb(':memory:'),now=Date.UTC(2026,11,21);
 try{
  const play=db.prepare('INSERT INTO play_events(user_plex_id,plex_rating_key,track_title,artist_name,started_at) VALUES (?,?,?,?,?)');
  for(let i=0;i<30;i++)play.run('listener',String(i),'Track '+i,'Artist '+String(i).padStart(2,'0'),now-i*1000);
  play.run('other','private','Private','Private',now);play.run('listener','future','Future','Future',now+1000);
  const data=buildListeningEditorial(db,'listener',now,{overview:true});
  assert.equal(data.recentArtworkCandidates.length,24);assert.deepEqual(data.recent,data.recentArtworkCandidates.slice(0,6));
  assert.equal(data.periods['30d'].artistArtworkCandidates.length,24);
  assert.deepEqual(data.periods['30d'].artists,data.periods['30d'].artistArtworkCandidates.slice(0,6));
  assert.equal(data.periods['30d'].total,30);assert.equal(data.periods['30d'].artistCount,30);
  assert(!data.recentArtworkCandidates.some(t=>['private','future'].includes(t.key)));
 }finally{db.close();}
});
