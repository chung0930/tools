const CACHE='chatroom-shell-v1';
self.addEventListener('install',e=>{self.skipWaiting()});
self.addEventListener('activate',e=>{e.waitUntil(clients.claim())});
self.addEventListener('fetch',e=>{
  const u=new URL(e.request.url);
  if(e.request.method!=='GET')return;
  if(!u.pathname.endsWith('/chat.html')&&!u.pathname.endsWith('chat.webmanifest')
     &&!u.pathname.includes('chat-icon-'))return;
  e.respondWith(fetch(e.request).then(r=>{
    const c=r.clone();caches.open(CACHE).then(k=>k.put(e.request,c));return r;
  }).catch(()=>caches.match(e.request)));
});
