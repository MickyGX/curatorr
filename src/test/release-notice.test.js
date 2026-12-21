import test from 'node:test';
import assert from 'node:assert/strict';
import { releaseNotice } from '../../public/release-notice.js';
test('release bell identifies a newer stable release and builds its notes link',()=>{
 const notice=releaseNotice({current:'v0.1.122',latest:'v0.1.123'});assert.equal(notice.state,'available');assert.equal(notice.href,'https://github.com/MickyGX/curatorr/releases/tag/v0.1.123');
 assert.equal(releaseNotice({current:'0.1.9',latest:'0.1.10'}).state,'available');
});
test('release bell does not announce older or equal releases to preview installations',()=>{
 assert.equal(releaseNotice({current:'v1.0.0-preview.1',latest:'v0.1.123'}).state,'current');
 assert.equal(releaseNotice({current:'v0.1.122',latest:'v0.1.122'}).state,'current');
 assert.equal(releaseNotice({current:'v1.0.0-preview.1',latest:'v1.0.0'}).state,'available');
});
test('missing or invalid release information has an explicit unavailable state',()=>{
 for(const data of [{},{current:'v0.1.122'},{current:'dev-123',latest:'v0.1.123'},{current:'v0.1.122',latest:'unexpected'},{current:'v0.1.122',latest:'v1.0.0-preview.1'}])assert.equal(releaseNotice(data).state,'unknown');
});
