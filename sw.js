/* 全台天氣 PWA service worker
   改版時把 VERSION +1，舊快取會在 activate 時清掉。 */
const VERSION = "v1";
const CACHE = "weather-shell-" + VERSION;
const SHELL = [
  "weather.html",
  "manifest.webmanifest",
  "weather-icon.svg",
  "weather-icon-maskable.svg"
];

self.addEventListener("install", (e) => {
  e.waitUntil(
    caches.open(CACHE)
      .then((c) => c.addAll(SHELL))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener("activate", (e) => {
  e.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(
        keys.filter((k) => k.startsWith("weather-shell-") && k !== CACHE)
            .map((k) => caches.delete(k))
      ))
      .then(() => self.clients.claim())
  );
});

self.addEventListener("fetch", (e) => {
  const req = e.request;
  if (req.method !== "GET") return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return; // Open-Meteo / MET Norway 直連，不攔

  const path = url.pathname;
  // 天氣資料：永遠抓網路，不快取，避免顯示舊資料
  if (path.endsWith("/weather-data.json") || path.includes("/villages/")) {
    e.respondWith(fetch(req));
    return;
  }
  // 頁面殼：network-first，離線或失敗時退回快取版
  if (req.mode === "navigate" || path.endsWith("/weather.html")) {
    e.respondWith(
      fetch(req)
        .then((res) => {
          const copy = res.clone();
          caches.open(CACHE).then((c) => c.put("weather.html", copy));
          return res;
        })
        .catch(() => caches.match("weather.html"))
    );
    return;
  }
  // 其餘同源靜態檔（manifest、圖示）：cache-first，背景更新
  e.respondWith(
    caches.match(req).then((hit) => {
      const net = fetch(req).then((res) => {
        if (res.ok) {
          const copy = res.clone();
          caches.open(CACHE).then((c) => c.put(req, copy));
        }
        return res;
      }).catch(() => hit);
      return hit || net;
    })
  );
});
