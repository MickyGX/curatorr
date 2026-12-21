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
