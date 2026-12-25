/* 全台天氣 PWA service worker
   作用域在站根目錄，所以只攔天氣頁相關路徑，其餘工具頁一律放行不攔、
   不寫快取，避免覆寫天氣頁離線殼或讓其他工具吃到舊快取（第三輪 1）。
   改版時把 VERSION +1，舊殼快取會在 activate 時清掉；資料快取獨立保留。 */
const VERSION = "v9";
const SHELL_CACHE = "weather-shell-" + VERSION;
const DATA_CACHE = "weather-data-v1";
const SHELL = [
  "weather.html",
  "manifest.webmanifest",
  "weather-icon.svg",
  "weather-icon-maskable.svg"
];

function isWeatherShell(path) {
  return path.endsWith("/weather.html")
    || path.endsWith("/manifest.webmanifest")
    || path.endsWith("/weather-icon.svg")
    || path.endsWith("/weather-icon-maskable.svg");
}
function isWeatherData(path) {
  return path.endsWith("/weather-data.json")
    || (path.includes("/villages/") && path.endsWith(".json"));
}

self.addEventListener("install", (e) => {
  e.waitUntil(
    caches.open(SHELL_CACHE)
      .then((c) => c.addAll(SHELL))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener("activate", (e) => {
  e.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(
        keys.filter((k) => k.startsWith("weather-shell-") && k !== SHELL_CACHE)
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

  // 天氣資料：network-first，成功存一份快取墊底，離線/失敗退回上次資料（第三輪 2）
  // 村里清單是靜態檔：cache-first 背景更新，不每次重抓
  if (path.includes("/villages/") && path.endsWith(".json")) {
    e.respondWith(caches.match(req, { cacheName: DATA_CACHE }).then((hit) => {
      const net = fetch(req).then((res) => {
        if (res.ok) { const c = res.clone(); caches.open(DATA_CACHE).then((ca) => ca.put(req, c)); }
        return res;
      }).catch(() => hit);
      return hit || net;
    }));
    return;
  }
  if (isWeatherData(path)) {
    e.respondWith(
      fetch(req)
        .then((res) => {
          if (res.ok) {
            const copy = res.clone();
            caches.open(DATA_CACHE).then((c) => c.put(req, copy));
            return res;
          }
          // 304/錯誤狀態：有快取就用快取，沒有才把原回應交回去
          return caches.match(req, { cacheName: DATA_CACHE }).then((hit) => hit || res);
        })
        .catch(() => caches.match(req, { cacheName: DATA_CACHE })
          .then((hit) => hit || Response.error()))
    );
    return;
  }

  // 天氣頁殼：network-first（no-cache 重新驗證，不吃舊 HTML），離線退回快取版
  if (path.endsWith("/weather.html")) {
    e.respondWith(
      fetch(req, { cache: "no-cache" })
        .then((res) => {
          if (res.ok) { // 404/500 錯誤頁不准蓋掉好的離線殼（第三輪 1）
            const copy = res.clone();
            caches.open(SHELL_CACHE).then((c) => c.put("weather.html", copy));
          }
          return res;
        })
        .catch(() => caches.match("weather.html", { cacheName: SHELL_CACHE }))
    );
    return;
  }

  // 天氣圖示 icons/*.webp：cache-first，背景更新（圖示不常變，快取後零請求）
  if (path.includes("/icons/") && path.endsWith(".webp")) {
    e.respondWith(
      caches.match(req, { cacheName: SHELL_CACHE }).then((hit) => {
        const net = fetch(req).then((res) => {
          if (res.ok) {
            const copy = res.clone();
            caches.open(SHELL_CACHE).then((c) => c.put(req, copy));
          }
          return res;
        }).catch(() => hit);
        return hit || net;
      })
    );
    return;
  }

  // 其餘天氣靜態檔（manifest、圖示）：cache-first，背景更新
  if (isWeatherShell(path)) {
    e.respondWith(
      caches.match(req, { cacheName: SHELL_CACHE }).then((hit) => {
        const net = fetch(req).then((res) => {
          if (res.ok) {
            const copy = res.clone();
            caches.open(SHELL_CACHE).then((c) => c.put(req, copy));
          }
          return res;
        }).catch(() => hit);
        return hit || net;
      })
    );
    return;
  }

  // 其他所有路徑（站上其他工具頁與檔案）：完全放行，不攔不快取
});

/* ===== 警特報推播（Web Push）：網站關著時由 A53 送出，SW 顯示原生通知 ===== */
self.addEventListener("push", (e) => {
  let data = {};
  try { data = e.data ? e.data.json() : {}; } catch (err) {
    data = { title: "全台天氣", body: e.data ? e.data.text() : "有新的天氣警特報" };
  }
  const title = data.title || "全台天氣警特報";
  e.waitUntil(self.registration.showNotification(title, {
    body: data.body || "點開看天氣頁",
    icon: "icons/weather-icon-192.png",
    badge: "icons/weather-icon-192.png",
    tag: data.tag || "weather-alert",
    renotify: true,
    data: { url: data.url || "weather.html" }
  }));
});

self.addEventListener("notificationclick", (e) => {
  e.notification.close();
  const target = new URL((e.notification.data && e.notification.data.url) || "weather.html",
                         self.registration.scope).href;
  e.waitUntil(clients.matchAll({ type: "window", includeUncontrolled: true }).then((list) => {
    for (const c of list) {
      if (c.url.startsWith(self.registration.scope) && "focus" in c) {
        if ("navigate" in c) c.navigate(target).catch(() => {});
        return c.focus();
      }
    }
    return clients.openWindow(target);
  }));
});

/* 訂閱被瀏覽器輪換時，用舊訂閱的公鑰重新訂閱；新 endpoint 需使用者回天氣頁複製給 A53 */
self.addEventListener("pushsubscriptionchange", (e) => {
  const opts = e.oldSubscription && e.oldSubscription.options;
  if (!opts || !opts.applicationServerKey) return;
  e.waitUntil(self.registration.pushManager.subscribe({
    userVisibleOnly: true, applicationServerKey: opts.applicationServerKey
  }).catch(() => {}));
});
