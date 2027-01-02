import { replay } from "../replay.js";
replay(document.querySelector("main"), "./");
if ("serviceWorker" in navigator) navigator.serviceWorker.register("../offline.js").catch(()=>{});
