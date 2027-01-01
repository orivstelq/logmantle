// Only cache the fixed public demo assets within this deployment.
const base = self.registration.scope;
const cacheName = "logmantle-replay-3-" + base;
const files = ["./", "style.css", "replay.js", "cluster.png", "demo/", "demo/demo.js",
  ...["healthy","leader-before-quorum","lost-reply","snapshot-catchup","compaction-under-load"].map(id=>"demo/"+id+".json")
].map(file=>new URL(file,base).href);
self.addEventListener("install",event=>event.waitUntil(caches.open(cacheName).then(c=>c.addAll(files))));
self.addEventListener("activate",event=>event.waitUntil(self.clients.claim()));
self.addEventListener("fetch",event=>{
  if(event.request.method==="GET"&&files.includes(event.request.url))
    event.respondWith(caches.open(cacheName).then(async c=>(await c.match(event.request))||fetch(event.request)));
});
