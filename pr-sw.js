/* 大字列印工具 PWA service worker
   只攔 pr.html 與它自己的 manifest/icon，其餘路徑一律放行，
   不干擾站上其他工具（例如天氣頁自己的 sw.js）。 */
const VERSION = "pr-v2";
const CACHE = "pr-shell-" + VERSION;
const SHELL = ["pr.html", "pr.webmanifest", "pr-icon.svg"];

function isPr(path) {
  return path.endsWith("/pr.html") || path.endsWith("/pr.webmanifest") ||
         path.endsWith("/pr-icon.svg");
}

self.addEventListener("install", (e) => {
  e.waitUntil(caches.open(CACHE).then((c) => c.addAll(SHELL)).then(() => self.skipWaiting()));
});

self.addEventListener("activate", (e) => {
  e.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(
        keys.filter((k) => k.startsWith("pr-shell-") && k !== CACHE)
            .map((k) => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener("fetch", (e) => {
  const req = e.request;
  if (req.method !== "GET") return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin || !isPr(url.pathname)) return;
  /* network-first：有網路拿新版並更新快取，離線退回快取版 */
  e.respondWith(
    fetch(req, { cache: "no-cache" })
      .then((res) => {
        if (res.ok) {
          const copy = res.clone();
          caches.open(CACHE).then((c) => c.put(req, copy));
        }
        return res;
      })
      .catch(() => caches.match(req, { cacheName: CACHE, ignoreSearch: true })
        .then((hit) => hit || Response.error()))
  );
});
