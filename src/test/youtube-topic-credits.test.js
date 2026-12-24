import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { resolveYouTubeTrackIdentity } from '../services/youtube.js';

describe('YouTube Topic channel artist credits', () => {
  for (const credit of ['Robin Dial feat. Ada Vale', 'Robin Dial ft. Ada Vale', 'Robin Dial & Ada Vale']) {
    it(`preserves ${credit} on the lead artist Topic channel`, () => {
      const identity = resolveYouTubeTrackIdentity({
        title: `${credit} - Blue Hour`, channelName: 'Robin Dial - Topic',
      });
      assert.equal(identity.artistCredit, credit);
      assert.equal(identity.title, 'Blue Hour');
      assert.equal(identity.artistSource, 'title');
    });
  }

  it('keeps a version suffix on a Topic upload from becoming an artist', () => {
    const identity = resolveYouTubeTrackIdentity({
      title: 'Blue Hour - Remastered 2011', channelName: 'Robin Dial - Topic',
    });
    assert.equal(identity.artistCredit, 'Robin Dial');
    assert.equal(identity.title, 'Blue Hour');
    assert.equal(identity.artistSource, 'channel');
  });

  it('keeps a meaningful hyphenated song title on a Topic upload intact', () => {
    const identity = resolveYouTubeTrackIdentity({
      title: 'Blue Hour - Part Two', channelName: 'Robin Dial - Topic',
    });
    assert.equal(identity.artistCredit, 'Robin Dial');
    assert.equal(identity.title, 'Blue Hour - Part Two');
    assert.equal(identity.artistSource, 'channel');
  });

  for (const channelName of ['Robin DialVEVO', 'Robin Dial Official', 'Robin Dial - Topic']) {
    it(`preserves a colon song title on ${channelName}`, () => {
      const identity = resolveYouTubeTrackIdentity({ title: 'Love: Part Two', channelName, allowColon: true });
      assert.equal(identity.artistName, 'Robin Dial');
      assert.equal(identity.title, 'Love: Part Two');
      assert.equal(identity.artistSource, 'channel');
    });
  }
});
