// Run with PLAYWRIGHT_MODULE pointing to an installed playwright/core package.
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || 'playwright');
const fs = require('node:fs');
const cp = require('node:child_process');
const assert = require('node:assert/strict');
const path = require('node:path');
(async () => {
  const browser = await chromium.launch({ headless: true, executablePath: process.env.CHROMIUM_PATH || undefined });
  try {
    const page = await browser.newPage();
    const base = fs.readFileSync('public/styles.css', 'utf8').replace(/@import[^;]+;/g, '');
    const versions = {
      before: cp.execFileSync('git', ['show', '7291a7a6a27feacbeee6f4a434c4d32a70ec8585:public/styles-layout.css'], { encoding: 'utf8' }),
      after: fs.readFileSync('public/styles-layout.css', 'utf8'),
    };
    for (const [version, css] of Object.entries(versions)) {
      for (const width of [700, 980, 981, 1280]) {
        for (const mode of ['direct', 'embedded', 'launcharr']) {
          await page.setViewportSize({ width: width + 30, height: 660 });
          const html = `<html data-embedded="${mode === 'direct' ? 0 : 1}" data-launcharr-embed="${mode === 'launcharr' ? 1 : 0}"><head><style>${base}\n${css}</style></head><body class="dash-body"><div class="dash-frame"><aside class="dash-sidebar"></aside><main class="dash-main"><header class="main-window-bar">Settings</header><div class="dash-content dash-content--settings"><div style="height:1800px">Lidarr settings</div><button>Last setting</button></div></main></div></body></html>`;
          await page.setContent(`<iframe style="width:${width}px;height:600px;border:0"></iframe>`);
          const frame = page.frames()[1];
          await frame.setContent('<!doctype html>' + html);
          const scroll = await frame.evaluate(() => {
            const main = document.querySelector('.dash-main');
            main.scrollTop = 100;
            window.scrollTo(0, 100);
            return { main: main.scrollTop, body: getComputedStyle(document.body).overflowY === 'hidden' ? 0 : window.scrollY };
          });
          const works = scroll.main > 0 || scroll.body > 0;
          assert.equal(works, !(version === 'before' && mode === 'embedded' && width > 980), `${version}/${mode}/${width}: ${JSON.stringify(scroll)}`);
          console.log(version, mode, width, scroll);
          if (width === 1280 && mode === 'embedded' && process.env.SCROLL_EVIDENCE_DIR) {
            fs.mkdirSync(process.env.SCROLL_EVIDENCE_DIR, { recursive: true });
            await page.screenshot({ path: path.join(process.env.SCROLL_EVIDENCE_DIR, `iframe-${version}.png`) });
          }
        }
      }
    }
  } finally { await browser.close(); }
})().catch(err => { console.error(err); process.exitCode = 1; });

