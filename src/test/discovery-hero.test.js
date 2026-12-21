import test from 'node:test';
import assert from 'node:assert/strict';
import { selectHeroArtwork } from '../../public/discovery-hero.js';

test('Discovery hero skips missing covers, deduplicates candidates and stops after three real images', async () => {
  const requested = [];
  const candidates = ['missing1','missing2','missing3','cover1','cover1','cover2','cover3','unused'];
  const selected = await selectHeroArtwork(candidates, async src => {
    requested.push(src);
    return src.startsWith('missing') ? null : { src };
  });
  assert.deepEqual(selected.map(i => i.src), ['cover1','cover2','cover3']);
  assert.deepEqual(requested, ['missing1','missing2','missing3','cover1','cover2','cover3']);
});

test('Discovery hero tolerates request failures and uses fewer covers when artwork is scarce', async () => {
  const selected = await selectHeroArtwork(['error','missing','cover'], async src => {
    if (src === 'error') throw Error('Image unavailable');
    return src === 'cover' ? { src } : null;
  });
  assert.deepEqual(selected, [{ src:'cover' }]);
  assert.deepEqual(await selectHeroArtwork([], async () => assert.fail()), []);
  assert.deepEqual(await selectHeroArtwork(['missing'], async () => null), []);
});

test('unheard cards fill eight slots in candidate order without scanning the whole library', async () => {
  const requested = [];
  const candidates = Array.from({length:50}, (_,i) => 'album-'+i);
  const selected = await selectHeroArtwork(candidates, async src => {
    requested.push(src);
    return Number(src.split('-')[1]) < 3 ? null : {src};
  }, 8);
  assert.deepEqual(selected.map(i=>i.src), candidates.slice(3,11));
  assert.equal(requested.length,12);
  const missing = [];
  assert.deepEqual(await selectHeroArtwork(candidates, async src=>{missing.push(src);return null;},8),[]);
  assert.equal(missing.length,24);
});

test('artist cards skip failed portraits and retain ten recommendations in ranking order',async()=>{
 const candidates=Array.from({length:24},(_,i)=>'artist-'+i);
 const selected=await selectHeroArtwork(candidates,async src=>Number(src.split('-')[1])%2?{src}:null,10);
 assert.deepEqual(selected.map(row=>row.src),candidates.filter((_,i)=>i%2).slice(0,10));
});

test('rediscovery fills four tracks in order while skipping missing and failed track artwork',async()=>{
 const selected=await selectHeroArtwork(['missing','track-1','error','track-2','track-3','track-4','later'],async src=>{
  if(src==='error')throw Error('Image request failed');
  return src==='missing'?null:{src};
 },4);
 assert.deepEqual(selected.map(t=>t.src),['track-1','track-2','track-3','track-4']);
});
