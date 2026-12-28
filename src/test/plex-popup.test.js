import { it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

it('keeps session polling through slow Home selection and a disconnected popup', async () => {
  const template = fs.readFileSync(new URL('../views/login.ejs', import.meta.url), 'utf8');
  const script = [...template.matchAll(/<script>([\s\S]*?)<\/script>/g)].map(m => m[1]).find(s => s.includes('pollPlexLoginStatus'));
  const handlers = {};
  let poll;
  let authenticated = false;
  let redirect = '';
  let stopped = false;
  let now = 0;
  const requests = [];
  const popup = { closed: true }; // COOP can sever the handle before login finishes.
  const window = {
    location: { origin: 'https://curatorr.test', search: '', assign: target => { redirect = target; } },
    open: () => popup,
    setInterval: fn => { poll = fn; return 1; },
    clearInterval: () => { stopped = true; },
    setTimeout() {},
    addEventListener: (name, fn) => { handlers[name] = fn; },
  };
  const button = { addEventListener: (_, fn) => { handlers.click = fn; }, getAttribute: () => '/auth/plex' };
  vm.runInNewContext(script, {
    window, document: { getElementById: () => button, documentElement: { dataset: { embedded: '1' } } },
    URL, URLSearchParams, Date: { now: () => now },
    fetch: async url => { requests.push(url); return { ok: true, json: async () => ({ ok: authenticated, redirect: '/overview' }) }; },
  });
  handlers.click({ preventDefault() {} });
  assert.equal(typeof poll, 'function');
  handlers.message({ origin: window.location.origin, data: { type: 'curatorr-plex-home-users-start' } });
  await poll();
  assert.equal(stopped, false);
  assert.equal(redirect, '');
  handlers.message({ origin: 'https://untrusted.test', data: { type: 'curatorr-plex-auth-complete', redirect: '/wrong' } });
  assert.equal(redirect, '');
  now = 4 * 60 * 1000;
  authenticated = true;
  await poll();
  assert.equal(redirect, '/overview');
  assert.equal(stopped, true);
  assert.deepEqual(requests, ['/api/plex/session/status', '/api/plex/session/status']);
});
