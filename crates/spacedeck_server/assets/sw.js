// Service worker for the spacedeck cockpit.
//
// It exists for one reason: an installable PWA needs one registered, on both
// Android and iOS. It deliberately does NOT cache API responses. A fleet
// cockpit showing yesterday's host list because a stale response was served
// from disk is worse than a cockpit that says it is offline — the whole point
// of the screen is that it is current.
//
// The shell is kept so the app still opens with no network; every request
// under the API goes to the network and fails visibly if it cannot.

// The server replaces the placeholder with its version and a digest of the
// shell it serves. A browser installs a new worker only when this file's bytes
// change, and a constant name here meant they never did: after an upgrade the
// old worker kept answering with the old page, indefinitely.
//
// The name is also scoped to this worker's registration. Cache Storage belongs
// to the origin, not the worker, so two cockpits served under different paths
// of one origin (`/deck/` and `/ops/` behind one `tailscale serve`) shared one
// `spacedeck-shell-` prefix, and each activation deleted the other's shell.
// `encodeURIComponent` leaves `-` as is; escaping it means the scope part of a
// name never contains one, so the `-` after it ends the scope and one scope's
// prefix can never begin another scope's name (`/deck/` against `/deck/-x/`).
const SHELL_SCOPE = encodeURIComponent(self.registration.scope).replace(/-/g, '%2D');
const SHELL_PREFIX = `spacedeck-shell-${SHELL_SCOPE}-`;
const SHELL = SHELL_PREFIX + '__SPACEDECK_SHELL_BUILD__';
// Exactly the names shells carried before they were scoped: the constant
// `v1`, then `<crate version>-<16 hex digest>`. Nothing broader, so another
// application's cache that merely shares the prefix is never matched.
const LEGACY_SHELL = /^spacedeck-shell-(v1|\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?-[0-9a-f]{16})$/;
const SHELL_FILES = ['./', './index.html', './manifest.webmanifest', './icon.svg'];
// The bundle, kept at install beside the shell. Best effort: a server started
// without `--cockpit` has no bundle, and its worker must still install. Without
// a copy, the first offline open after a visit (or after an upgrade, whose new
// cache starts empty) showed "the bundle did not load" instead of the cockpit
// saying it cannot reach the server.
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
  // Drop older shells, so a deployed update is not shadowed by a cache nobody
  // knows how to clear from a phone. Only this scope's own: Cache Storage is
  // shared by the whole origin, and neither a cockpit served beside other apps
  // (`tailscale serve`, a reverse proxy path) nor another cockpit under a
  // different path may lose its cache. A shell named before scoping (the
  // constant `v1` name, then `<version>-<digest>`, after the prefix) is dropped
  // too, or it would stay on every device forever: no current worker owns it.
  // `LEGACY_SHELL` never matches a scoped name, which carries `%3A` from its
  // encoded scheme where a version must be. Only an unupgraded worker under another path
  // still reads one, and that worker deleted every other key on the origin,
  // this one's shell included, and refills its cache from the network.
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
  // The path below this worker's scope, so a cockpit mounted under a reverse
  // proxy's path (`/deck/api/v1/…`) is recognised exactly as one at the root.
  const scope = new URL(self.registration.scope).pathname;
  const path = url.pathname.startsWith(scope)
    ? url.pathname.slice(scope.length)
    : url.pathname.replace(/^\//, '');
  // Fleet state, authenticated requests, and a URL that still carries a
  // one-time token are never cached. The Rust bundle removes `?token=` before
  // it starts, but keeping this guard in the worker closes the race on the
  // first navigation and protects future endpoints under the same origin.
  if (event.request.method !== 'GET'
      || path.startsWith('api/')
      || path === 'mcp' || path.startsWith('mcp/')
      || url.searchParams.has('token')
      || event.request.headers.has('authorization')) {
    return;
  }
  // Network first; the cache answers only when the network did not. A page
  // that is reachable is always the page the server serves now, and a copy of
  // each shell and bundle file fetched is kept for the next time it is not.
  const cached = () => caches.open(SHELL).then((cache) => cache.match(event.request, { ignoreSearch: true }));
  event.respondWith(
    fetch(event.request)
      .then((response) => {
        // A reverse proxy in front of a stopped spacedeck (`tailscale serve`,
        // nginx) answers 502/503/504 — for the page that is being offline,
        // and a cached page that says "cannot reach the server" beats the
        // proxy's blank error page.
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
