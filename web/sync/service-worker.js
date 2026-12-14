const shellCache = 'kraken-sync-shell-v25';
const shell = ['/', '/app.js', '/automations.mjs', '/protobuf.mjs', '/markdown-it.mjs', '/style.css', '/manifest.webmanifest', '/icon-256.png', '/icon-512.png'];

self.addEventListener('install', event => {
  event.waitUntil(caches.open(shellCache).then(cache => cache.addAll(shell)));
});

self.addEventListener('activate', event => {
  event.waitUntil(caches.keys().then(keys => Promise.all(keys
    .filter(key => key.startsWith('kraken-sync-shell-') && key !== shellCache)
    .map(key => caches.delete(key)))));
});

self.addEventListener('fetch', event => {
  const url = new URL(event.request.url);
  if (event.request.method !== 'GET' || url.origin !== self.location.origin || url.search || !shell.includes(url.pathname)) return;
  event.respondWith(fetch(event.request).catch(async () => {
    const cache = await caches.open(shellCache);
    return await cache.match(url.pathname) ?? Response.error();
  }));
});

self.addEventListener('push', event => {
  let title = '';
  try {
    const data = event.data?.json();
    if (typeof data?.title === 'string') title = data.title.replace(/[\x00-\x1f\x7f]/g, '').trim().slice(0, 160);
  } catch { /* Show a generic notification when a title is unavailable. */ }
  event.waitUntil(self.registration.showNotification(title || 'Kraken', {
    body: 'Open Kraken to see the update.',
    icon: '/icon-256.png',
  }));
});

self.addEventListener('notificationclick', event => {
  event.notification.close();
  event.waitUntil((async () => {
    const home = new URL('/', self.location.origin).href;
    const windows = await clients.matchAll({ type: 'window', includeUncontrolled: true });
    const existing = windows.find(window => window.url === home);
    if (existing) await existing.focus();
    else await clients.openWindow(home);
  })());
});
