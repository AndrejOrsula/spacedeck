// Service worker for the spacedeck cockpit.
//
// It exists for one reason: an installable PWA needs one registered, on both
// Android and iOS. It deliberately does NOT cache API responses. A fleet
// cockpit showing yesterday's host list because a stale response was served
// from disk is worse than a cockpit that says it is offline — the whole point
// of the screen is that it is current.
//
// The shell is cached so the app opens without a network round trip; every
// request under /api/ goes to the network and fails visibly if it cannot.

const SHELL = 'spacedeck-shell-v1';
const SHELL_FILES = ['./', './index.html', './manifest.webmanifest', './icon.svg'];

self.addEventListener('install', (event) => {
  event.waitUntil(caches.open(SHELL).then((cache) => cache.addAll(SHELL_FILES)));
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  // Drop older shells, so a deployed update is not shadowed forever by a cache
  // nobody knows how to clear from a phone.
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(keys.filter((key) => key !== SHELL).map((key) => caches.delete(key)))
    )
  );
  self.clients.claim();
});

self.addEventListener('fetch', (event) => {
  const url = new URL(event.request.url);
  if (url.pathname.startsWith('/api/') || url.pathname.startsWith('/mcp')) {
    return; // Never cached. Fleet state has no shelf life.
  }
  event.respondWith(
    caches.match(event.request).then((hit) => hit || fetch(event.request))
  );
});
