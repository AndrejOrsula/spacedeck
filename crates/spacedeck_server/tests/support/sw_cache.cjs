// Run with: node --test crates/spacedeck_server/tests/support/sw_cache.cjs
// Cache Storage and fetch are external browser boundaries. Execute the actual
// worker, keeping two same-origin caches in insertion order, as browsers do.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const path = require('node:path');
const source = fs.readFileSync(path.join(__dirname, '../../assets/sw.js'), 'utf8');

for (const network of ['offline', '503']) {
  for (const ownHit of [true, false]) {
    test(`fallback uses only current shell: network=${network}, ownHit=${ownHit}`, async () => {
      const scope = 'https://example.test/deck/';
      const url = new URL('./index.html', scope).href;
      const ownName = `spacedeck-shell-${encodeURIComponent(scope).replace(/-/g, '%2D')}-__SPACEDECK_SHELL_BUILD__`;
      const stores = new Map([
        ['foreign-app', new Map([[url, new Response('foreign')]])],
        [ownName, new Map(ownHit ? [[url, new Response('own')]] : [])],
      ]);
      const key = (request, { ignoreSearch = false } = {}) => {
        const parsed = new URL(request.url);
        if (ignoreSearch) parsed.search = '';
        return parsed.href;
      };
      const caches = {
        open: async (name) => ({ match: async (request, options) => stores.get(name)?.get(key(request, options)) }),
        match: async (request, options) => {
          for (const store of stores.values()) {
            if (store.has(key(request, options))) return store.get(key(request, options));
          }
        },
      };
      const listeners = new Map();
      const context = {
        self: { registration: { scope }, addEventListener: (name, handler) => listeners.set(name, handler) },
        caches, URL, Response,
        fetch: async () => {
          if (network === 'offline') throw new Error('offline');
          return new Response('proxy unavailable', { status: 503 });
        },
      };
      vm.runInNewContext(source, context, { filename: 'sw.js' });
      let answer;
      listeners.get('fetch')({
        request: new Request(url + '?v=1'),
        respondWith: (response) => { answer = response; },
        waitUntil: () => assert.fail('fallback must not write caches'),
      });
      assert.ok(answer, 'worker must handle shell fallback');
      const response = await answer;
      assert.equal(await response.text(), ownHit ? 'own' : network === 'offline' ? '' : 'proxy unavailable');
      assert.equal(response.status, ownHit ? 200 : network === 'offline' ? 0 : 503);
    });
  }
}
