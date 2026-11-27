// Cache the installable shell for offline startup; never cache API responses.

// The server replaces the versioned build placeholder. Scope cache names so
// cockpits on the same origin cannot delete each other's caches. Escaping `-`
// keeps the scope delimiter unambiguous (`/deck/` versus `/deck/-x/`).
const SHELL_SCOPE = encodeURIComponent(self.registration.scope).replace(/-/g, '%2D');
const SHELL_PREFIX = `spacedeck-shell-${SHELL_SCOPE}-`;
const SHELL = SHELL_PREFIX + '__SPACEDECK_SHELL_BUILD__';
// Match only prior unscoped shell names (`v1` or version plus digest).
const LEGACY_SHELL = /^spacedeck-shell-(v1|\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?-[0-9a-f]{16})$/;
const SHELL_FILES = ['./', './index.html', './manifest.webmanifest', './icon.svg'];
// Bundle files are optional: servers without `--cockpit` must still install.
const BUNDLE_FILES = ['./cockpit.js', './cockpit_bg.wasm'];
const KEPT_FILES = [...SHELL_FILES, ...BUNDLE_FILES];

self.addEventListener('install', (event) => {
  event.waitUntil(caches.open(SHELL).then((cache) => Promise.all([
    cache.addAll(SHELL_FILES),
    Promise.allSettled(BUNDLE_FILES.map((file) => cache.add(file))),
  ])));
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  // Delete obsolete caches for this scope and known pre-scope names only.
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(
        keys
          .filter((key) =>
            (key.startsWith(SHELL_PREFIX) && key !== SHELL) ||
            LEGACY_SHELL.test(key))
          .map((key) => caches.delete(key))
      )
    )
  );
  self.clients.claim();
});

self.addEventListener('fetch', (event) => {
  const url = new URL(event.request.url);
  // Resolve paths relative to this worker's scope, including proxy mounts.
  const scope = new URL(self.registration.scope).pathname;
  const path = url.pathname.startsWith(scope)
    ? url.pathname.slice(scope.length)
    : url.pathname.replace(/^\//, '');
  // Never cache API/MCP, authenticated, or token-bearing requests.
  if (event.request.method !== 'GET'
      || path.startsWith('api/')
      || path === 'mcp' || path.startsWith('mcp/')
      || url.searchParams.has('token')
      || event.request.headers.has('authorization')) {
    return;
  }
  // Network first; cached shell files provide offline fallback.
  const cached = () => caches.open(SHELL).then((cache) => cache.match(event.request, { ignoreSearch: true }));
  event.respondWith(
    fetch(event.request)
      .then((response) => {
        // Use the cached shell for server errors when available.
        if (response.status >= 500) {
          return cached().then((hit) => hit || response);
        }
        if (response.ok && KEPT_FILES.some((file) => new URL(file, self.registration.scope).href === url.href)) {
          const copy = response.clone();
          const stored = caches.open(SHELL).then((cache) => cache.put(event.request, copy));
          event.waitUntil(stored);
        }
        return response;
      })
      .catch(() => cached().then((hit) => hit || Response.error()))
  );
});
