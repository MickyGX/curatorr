import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { setImmediate } from 'node:timers/promises';

const source = fs.readFileSync(new URL('../../public/version-badge.js',import.meta.url),'utf8');
async function render({ next = true, quickStart = false, version = '1.0.0-preview.example' } = {}) {
  const appended = [];
  const element = () => ({
    dataset: {}, textContent: '', innerHTML: '', handlers: {}, removed: false,
    setAttribute() {}, addEventListener(type,fn) { this.handlers[type]=fn; }, remove() { this.removed=true; }, appendChild() {}, insertBefore() {}, prepend() {}, focus() {},
    querySelector() { return element(); }, querySelectorAll() { this.links ||= [element()]; return this.links; },
  });
  const status = element();
  const body = { dataset: {}, classList: { contains: () => next }, appendChild: node => appended.push(node) };
  const document = {
    body, documentElement: { dataset: { theme: 'night' } },
    querySelector: selector => selector === '.main-window-status' ? status : selector === '.user-meta .role' ? { textContent: 'admin' } : null,
    getElementById: () => null, createElement: element,
  };
  const context = {
    document, localStorage: { getItem() { return null; }, setItem(key,value) { if(key==='curatorr-release-welcome-seen')appended.seen=value; } },
    window: { addEventListener() {}, removeEventListener() {}, matchMedia: () => ({ matches: false }) },
    fetch: async url => ({ ok: true, json: async () => url === '/api/version' ? { current: version } : { show: quickStart, steps: ['Old dashboard instruction'] } }),
  };
  vm.runInNewContext(source,context);
  await setImmediate();
  return appended;
}

test('preview welcome renders and links to a guide rather than an unpublished release', async () => {
  const dialog = (await render()).find(node => node.id === 'releaseWelcomeBackdrop');
  assert(dialog, 'Welcome must render rather than silently fail');
  assert(dialog.innerHTML.includes('Preview guide'));
  assert(dialog.innerHTML.includes('Listening Room now plays Plex audio'));
  assert(dialog.innerHTML.includes('Direct acquisition is experimental; real-service validation is still open'));
  assert(!dialog.innerHTML.includes('releases/tag/'));
  assert(!dialog.innerHTML.includes('Dashboard Settings'));
  assert(!dialog.innerHTML.includes('release-welcome-settings'),'Appearance stays in Settings and the account menu');
});

test('Classic welcome retains release links and established settings destination', async () => {
  const dialog = (await render({ next: false, version: '0.1.122' })).find(node => node.id === 'releaseWelcomeBackdrop');
  assert(dialog.innerHTML.includes('releases/tag/v0.1.122'));
  assert(dialog.innerHTML.includes('Dashboard Settings'));
});

test('new onboarding uses current navigation and retains its dismissible dialog', async () => {
  const dialog = (await render({ quickStart: true })).find(node => node.id === 'quickStartBackdrop');
  assert(dialog);
  assert(dialog.innerHTML.includes('Open Connections'));
  assert(!dialog.innerHTML.includes('Old dashboard instruction'));
  assert(!dialog.innerHTML.includes('Sidebar Settings'));
  assert(dialog.innerHTML.includes('quick-start-close'));
});

test('announcement links dismiss and mark it seen before persistent-player navigation',async()=>{
 const rendered=await render(),dialog=rendered.find(node=>node.id==='releaseWelcomeBackdrop');assert.equal(dialog.removed,false);dialog.links[0].handlers['curatorr:before-navigate']();assert.equal(dialog.removed,true);assert.equal(rendered.seen,'v1.0.0-preview.example');
});
