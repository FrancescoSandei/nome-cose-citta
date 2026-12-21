// Collega i telefoni che hanno scritto lo stesso codice, senza account.
// Usa due broker MQTT pubblici insieme: se uno non risponde basta l'altro.
// I messaggi sono cifrati con una chiave ricavata dal codice della partita.
{
const BROKERS=['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt'];
const enc=new TextEncoder(),dec=new TextDecoder();
async function join(name){
  if(!window.mqtt||!window.crypto?.subtle)throw Error('rete');
  const base=await crypto.subtle.importKey('raw',enc.encode(name),'PBKDF2',false,['deriveBits','deriveKey']);
  const par=s=>({name:'PBKDF2',hash:'SHA-256',salt:enc.encode('nome-cose-citta/'+s),iterations:150000});
  const topic='nome-cose-citta/v1/'+[...new Uint8Array(await crypto.subtle.deriveBits(par('stanza'),base,128))].map(b=>b.toString(16).padStart(2,'0')).join('');
  const key=await crypto.subtle.deriveKey(par('chiave'),base,{name:'AES-GCM',length:256},false,['encrypt','decrypt']);
  const id=[...crypto.getRandomValues(new Uint8Array(8))].map(b=>b.toString(36)).join('');
  let mine={},seq=0,last=0,timer=0,open=true,hs=[];
  const P={[id]:{peer:id,sameTab:true,presence:mine}},at={},sq={},gone={};
  const fire=()=>hs.forEach(h=>h({peers:Object.values(P)}));
  async function send(extra){
    const iv=crypto.getRandomValues(new Uint8Array(12)),n=++seq;
    const body=new Uint8Array(await crypto.subtle.encrypt({name:'AES-GCM',iv},key,enc.encode(JSON.stringify({id,n,...extra}))));
    const out=new Uint8Array(12+body.length);out.set(iv);out.set(body,12);
    for(const c of clients)if(c.connected)c.publish(topic,out,{qos:0});
  }
  // beat: il tempo rimasto non si rimanda, perché sarebbe vecchio.
  const state=beat=>{last=Date.now();const p={...mine};if(beat)delete p.k;return send({p})};
  const soon=()=>{if(!timer)timer=setTimeout(()=>{timer=0;if(open)state()},120)};
  async function hear(buf){
    let d;try{const b=new Uint8Array(buf);if(b.length>20000)return;d=JSON.parse(dec.decode(await crypto.subtle.decrypt({name:'AES-GCM',iv:b.slice(0,12)},key,b.slice(12))))}catch{return}
    if(!open||!d||typeof d.id!='string'||d.id===id||!(d.n>(sq[d.id]||0))||gone[d.id])return;
    sq[d.id]=d.n;at[d.id]=Date.now();
    if(d.bye){gone[d.id]=1;delete P[d.id];return fire()}
    if(d.hi)soon();
    if(d.p&&typeof d.p=='object'){if(!P[d.id]&&Object.keys(P).length>=24)return;P[d.id]={peer:d.id,sameTab:false,presence:d.p};fire()}
  }
  const ready=[],clients=BROKERS.map(u=>{
    const c=mqtt.connect(u,{clientId:'ncc'+Math.random().toString(36).slice(2,14),keepalive:30,reconnectPeriod:2000,connectTimeout:8000});
    c.on('error',()=>{});c.on('message',(_,b)=>hear(b));
    ready.push(new Promise(ok=>c.on('connect',()=>c.subscribe(topic,{qos:0},e=>{if(!e){ok(true);send({hi:1,p:mine})}}))));
    return c});
  const wait=ms=>new Promise(r=>setTimeout(r,ms));
  await Promise.race([Promise.all(ready),wait(3000)]);
  if(!clients.some(c=>c.connected))await Promise.race([...ready,wait(9000)]);
  const wake=()=>{if(document.visibilityState==='visible'){for(const c of clients)if(!c.connected)c.reconnect();send({hi:1,p:mine})}};
  const bye=()=>send({bye:1});
  const loop=setInterval(()=>{const t=Date.now();if(t-last>4000)state(true);let x=0;for(const i in P)if(i!==id&&t-at[i]>20000){delete P[i];x=1}if(x)fire()},1000);
  const close=()=>{open=false;clearInterval(loop);clearTimeout(timer);document.removeEventListener('visibilitychange',wake);clients.forEach(c=>c.end(true))};
  if(!clients.some(c=>c.connected)){close();throw Error('rete')}
  document.addEventListener('visibilitychange',wake);
  return{
    presence:async p=>{mine={...mine,...p};for(const k in mine)if(mine[k]===null)delete mine[k];mine=structuredClone(mine);P[id].presence=mine;soon();setTimeout(fire)},
    onPeers:h=>{hs.push(h);setTimeout(fire);return()=>{hs=hs.filter(x=>x!==h)}},
    leave:async()=>{open=false;await bye();setTimeout(close,400)}
  };
}
window.claude={use:async n=>n==='room'?{join}:null};
}
