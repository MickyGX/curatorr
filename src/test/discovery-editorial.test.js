import test from 'node:test';
import assert from 'node:assert/strict';
import Database from 'better-sqlite3';
import {getDiscoveryRecommendations} from '../services/discovery-editorial.js';
test('Discovery reads only the selected listener stored recommendations, respects visibility and limits',()=>{
 const db=new Database(':memory:');try{
 db.exec('CREATE TABLE suggested_artists(user_plex_id TEXT,artist_name TEXT,total_score REAL,status TEXT,source TEXT)');
 const add=db.prepare('INSERT INTO suggested_artists VALUES (?,?,?,?,?)');
 add.run('alice','Similar',100,'suggested','lastfm-similar');add.run('alice','Dismissed',200,'dismissed','library-affinity');add.run('bob','Private',300,'suggested','library-affinity');
 for(let i=0;i<12;i++)add.run('alice','Artist '+i,50-i,'suggested','library-affinity');
 const rows=getDiscoveryRecommendations(db,'alice');assert.equal(rows.length,10);assert.equal(rows[0].artist,'Similar');assert(!rows.some(a=>['Dismissed','Private'].includes(a.artist)));
 const hidden=getDiscoveryRecommendations(db,'alice',{includeSimilar:false});assert.equal(hidden.length,10);assert.equal(hidden[0].artist,'Artist 0');assert.deepEqual(getDiscoveryRecommendations(db,''),[]);
 }finally{db.close();}
});
