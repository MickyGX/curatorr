import test from 'node:test';
import assert from 'node:assert/strict';
import ejs from 'ejs';
import { fileURLToPath } from 'node:url';

const partial = name => fileURLToPath(new URL('../views/partials/' + name + '.ejs', import.meta.url));
const data = (source, role) => ({
  uiNext: true, role, actualRole: role, csrfToken: 'test', adminPreview: null,
  user: { source, username: 'Listener', avatar: 'https://plex.tv/avatar/example.png' },
});

test('music accounts retain their avatar and omit the administrator context banner', async () => {
  for (const source of ['plex','jellyfin','emby','navidrome']) {
    for (const role of ['user','admin']) {
      const locals = data(source,role);
      const menu = await ejs.renderFile(partial('user-menu'),locals);
      const banner = await ejs.renderFile(partial('plex-banner'),locals);
      assert(menu.includes('src="https://plex.tv/avatar/example.png"'));
      assert(!menu.includes('b-admin-avatar'));
      assert.equal(banner.trim(),'');
      assert.equal(menu.includes('href="/settings"'),role === 'admin');
    }
  }
});

test('local server administrator retains its distinct icon and account guidance', async () => {
  const locals = data('local','admin');
  const menu = await ejs.renderFile(partial('user-menu'),locals);
  const banner = await ejs.renderFile(partial('plex-banner'),locals);
  assert(menu.includes('b-admin-avatar'));
  assert(banner.includes('Server administrator'));
  assert(banner.includes('you are not signed in as this listener') || banner.includes('Sign in with your music account'));
});

test('regular local accounts do not receive server-administrator guidance in B', async () => {
  assert.equal((await ejs.renderFile(partial('plex-banner'),data('local','user'))).trim(),'');
});
