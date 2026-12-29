import test from 'node:test';
import assert from 'node:assert/strict';
import ejs from 'ejs';
import { fileURLToPath } from 'node:url';

test('arrival artwork candidates retain matching album details, safe links and a bounded pool', async()=>{
 const rows=Array.from({length:30},(_,i)=>({artistName:'Artist & '+i,albumTitle:'Album <'+i+'>'}));
 const html=await ejs.renderFile(fileURLToPath(new URL('../views/partials/discovery-arrivals.ejs',import.meta.url)),{recentAddedAlbums:rows});
 assert.equal((html.match(/<template data-arrival-card/g)||[]).length,24);
 assert.match(html,/Album &lt;0&gt;/);
 assert.match(html,/artist=Artist%20%26%200&amp;album=Album%20%3C0%3E&amp;noArtistFallback=1/);
 assert.match(html,/href="\/tracks\?q=Artist%20%26%200"/);
 assert(!html.includes('/icons/next/music.svg'));
 assert(!html.includes('Album &lt;24&gt;'));
});
