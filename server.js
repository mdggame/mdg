// MDG — сервер для общих тегов и мультиплеера. Без зависимостей: нужен только Node.js 18+.
const http=require('http'),fs=require('fs'),path=require('path'),zlib=require('zlib'),crypto=require('crypto');
const PORT=+process.env.PORT||3000,DATA=process.env.DATA_DIR||path.join(__dirname,'data'),ADMIN=process.env.ADMIN_KEY||'';
const MAX_TAGS=1200,SEND_TAGS=250,MAX_IMG=120000,MAX_MSG=200*1024,MAX_CLIENTS=300,PER_IP=10,GUID='258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
fs.mkdirSync(DATA,{recursive:true});
const TF=path.join(DATA,'tags.json');
let tags=[];try{tags=JSON.parse(fs.readFileSync(TF,'utf8'));if(!Array.isArray(tags))tags=[]}catch(e){}
let dirty=false;
function save(){if(!dirty)return;dirty=false;fs.writeFile(TF+'.tmp',JSON.stringify(tags),e=>{if(!e)fs.rename(TF+'.tmp',TF,()=>{})})}
setInterval(save,5000);process.on('SIGTERM',()=>{try{fs.writeFileSync(TF,JSON.stringify(tags))}catch(e){}process.exit(0)});

// ---------- внешняя база (Upstash Redis, бесплатно): теги переживают перезапуск и сон сервера ----------
const RURL=(process.env.UPSTASH_REDIS_REST_URL||'').replace(/\/$/,''),RTOK=process.env.UPSTASH_REDIS_REST_TOKEN||'',HKEY='mdg:tags';
async function rcmd(c){const r=await fetch(RURL,{method:'POST',headers:{Authorization:'Bearer '+RTOK,'Content-Type':'application/json'},body:JSON.stringify(c)});if(!r.ok)throw new Error('redis http '+r.status);const j=await r.json();if(j.error)throw new Error(j.error);return j.result}
const rq=[];let rbusy=false;
function rpush(c){if(!RURL)return;rq.push(c);rrun()}
async function rrun(){if(rbusy)return;rbusy=true;while(rq.length){try{await rcmd(rq[0]);rq.shift()}catch(e){console.error('redis write failed:',e.message);if(rq.length>500)rq.splice(0,rq.length-500);await new Promise(r=>setTimeout(r,3000))}}rbusy=false}
async function rload(){if(!RURL){console.log('Внешняя база не задана: теги хранятся в файле (на бесплатном хостинге он стирается).');return}
 try{let cur='0',got=[];do{const r=await rcmd(['HSCAN',HKEY,cur,'COUNT','20']);cur=String(r[0]);const a=r[1]||[];for(let i=0;i<a.length;i+=2){try{const o=JSON.parse(a[i+1]);if(o&&o.id&&o.d)got.push(o)}catch(e){}}}while(cur!=='0');
  const have=new Set(tags.map(x=>x.id)),add=got.filter(x=>!have.has(x.id));tags=tags.concat(add).sort((a,b)=>(a.d.t||0)-(b.d.t||0));
  while(tags.length>MAX_TAGS){const o=tags.shift();rpush(['HDEL',HKEY,o.id])}dirty=true;add.forEach(x=>broadcast({t:'tag',id:x.id,d:x.d}));
  tags.forEach(x=>{if(!got.some(g=>g.id===x.id))rpush(['HSET',HKEY,x.id,JSON.stringify(x)])});console.log('redis: загружено тегов',got.length)}catch(e){console.error('redis load failed:',e.message)}}
const chatLog=[];
// ---------- http ----------
const HP=['index.html','public/index.html'].map(f=>path.join(__dirname,f)).find(f=>fs.existsSync(f));if(!HP){console.error('Не найден index.html рядом с server.js');process.exit(1)}
const html=fs.readFileSync(HP),gz=zlib.gzipSync(html,{level:9}),etag='"'+crypto.createHash('md5').update(html).digest('hex')+'"';
const server=http.createServer((req,res)=>{
 const u=new URL(req.url,'http://x');
 if(u.pathname==='/'||u.pathname==='/index.html'){
  if(req.headers['if-none-match']===etag){res.writeHead(304,{ETag:etag});return res.end()}
  const h={'Content-Type':'text/html; charset=utf-8','ETag':etag,'Cache-Control':'no-cache'};
  if((req.headers['accept-encoding']||'').includes('gzip')){h['Content-Encoding']='gzip';res.writeHead(200,h);res.end(gz)}else{res.writeHead(200,h);res.end(html)}return}
 if(u.pathname==='/health'){res.writeHead(200);return res.end('ok')}
 if(ADMIN&&u.searchParams.get('key')===ADMIN){
  if(u.pathname==='/admin/clear'){tags=[];dirty=true;save();rpush(['DEL',HKEY]);broadcast({t:'clear'});res.writeHead(200);return res.end('cleared')}
  if(u.pathname==='/admin/del'){const id=u.searchParams.get('id');const n=tags.length;tags=tags.filter(x=>x.id!==id);dirty=true;rpush(['HDEL',HKEY,id]);broadcast({t:'tagdel',id});res.writeHead(200);return res.end('deleted '+(n-tags.length))}
  if(u.pathname==='/admin/stats'){res.writeHead(200,{'Content-Type':'application/json'});return res.end(JSON.stringify({tags:tags.length,players:clients.size}))}}
 res.writeHead(404);res.end('not found')});
// ---------- websocket (minimal RFC 6455) ----------
const clients=new Set(),players=new Map(),ipCount={};let nextId=1;
function frame(op,p){const n=p.length;let h;if(n<126)h=Buffer.from([128|op,n]);else if(n<65536){h=Buffer.alloc(4);h[0]=128|op;h[1]=126;h.writeUInt16BE(n,2)}else{h=Buffer.alloc(10);h[0]=128|op;h[1]=127;h.writeUInt32BE(0,2);h.writeUInt32BE(n,6)}return Buffer.concat([h,p])}
function send(c,o,droppable){if(c.socket.destroyed||!c.ok)return;if(droppable&&c.socket.writableLength>262144)return;c.socket.write(frame(1,Buffer.from(typeof o==='string'?o:JSON.stringify(o))))}
function broadcast(o,except){const s=JSON.stringify(o);clients.forEach(c=>{if(c!==except)send(c,s)})}
server.on('upgrade',(req,socket)=>{
 const key=req.headers['sec-websocket-key'],ip=((req.headers['x-forwarded-for']||'').split(',')[0].trim())||req.socket.remoteAddress||'?';
 if(!key||String(req.headers.upgrade).toLowerCase()!=='websocket'||clients.size>=MAX_CLIENTS||(ipCount[ip]||0)>=PER_IP){socket.destroy();return}
 const acc=crypto.createHash('sha1').update(key+GUID).digest('base64');
 socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+acc+'\r\n\r\n');socket.setNoDelay(true);
 const c={socket,id:'p'+(nextId++),ip,buf:Buffer.alloc(0),frag:null,fragLen:0,alive:true,ok:true,tok:5,tt:Date.now()};
 ipCount[ip]=(ipCount[ip]||0)+1;clients.add(c);
 socket.on('data',d=>{c.buf=Buffer.concat([c.buf,d]);if(c.buf.length>MAX_MSG*2){socket.destroy();return}try{parse(c)}catch(e){socket.destroy()}});
 const drop=()=>{if(!clients.has(c))return;clients.delete(c);players.delete(c.id);c.ok=false;ipCount[ip]=Math.max(0,(ipCount[ip]||1)-1)};
 socket.on('close',drop);socket.on('end',drop);socket.on('error',()=>{});
 send(c,{t:'hello',id:c.id});chatLog.slice(-8).forEach(o=>send(c,o));
 let i=Math.max(0,tags.length-SEND_TAGS),step=()=>{let n=0;while(i<tags.length&&n<10){send(c,{t:'tag',id:tags[i].id,d:tags[i].d});i++;n++}if(i<tags.length&&c.ok)setTimeout(step,15)};step()});
function parse(c){for(;;){const b=c.buf;if(b.length<2)return;const fin=!!(b[0]&128),op=b[0]&15,mk=!!(b[1]&128);let len=b[1]&127,off=2;
 if(len===126){if(b.length<4)return;len=b.readUInt16BE(2);off=4}else if(len===127){if(b.length<10)return;if(b.readUInt32BE(2)){c.socket.destroy();return}len=b.readUInt32BE(6);off=10}
 if(len>MAX_MSG||!mk){c.socket.destroy();return}
 const end=off+4+len;if(b.length<end)return;const m=b.subarray(off,off+4),pl=Buffer.from(b.subarray(off+4,end));for(let i=0;i<pl.length;i++)pl[i]^=m[i&3];c.buf=b.subarray(end);
 if(op===8){c.socket.end(frame(8,Buffer.alloc(0)));return}
 if(op===9){c.socket.write(frame(10,pl));continue}
 if(op===10){c.alive=true;continue}
 if(op===1||op===0){if(op===1){c.frag=[];c.fragLen=0}if(!c.frag)continue;c.frag.push(pl);c.fragLen+=pl.length;if(c.fragLen>MAX_MSG){c.socket.destroy();return}if(fin){const s=Buffer.concat(c.frag).toString('utf8');c.frag=null;onMsg(c,s)}}}}
// ---------- messages ----------
const num=(v,a,b)=>typeof v==='number'&&isFinite(v)&&v>=a&&v<=b;
function cleanName(s){return String(s||'Игрок').replace(/[\u0000-\u001f<>]/g,'').trim().slice(0,16)||'Игрок'}
function okTag(d){return d&&num(d.x,-3000,3000)&&num(d.z,-3000,3000)&&num(d.y,-20,80)&&num(d.nx,-1.01,1.01)&&num(d.nz,-1.01,1.01)&&num(d.w,.2,8)&&num(d.h,.2,8)&&typeof d.img==='string'&&d.img.length<=MAX_IMG&&/^data:image\/png;base64,[A-Za-z0-9+\/=]+$/.test(d.img)}
function onMsg(c,s){let m;try{m=JSON.parse(s)}catch(e){return}if(!m||typeof m!=='object')return;
 if(m.t==='p'){const d=m.d||{};if(!num(d.x,-3000,3000)||!num(d.z,-3000,3000))return;players.set(c.id,{d:{x:d.x,y:num(d.y,-20,80)?d.y:0,z:d.z,a:num(d.a,-10,10)?d.a:0,n:cleanName(d.n),h:num(d.h,0,360)?d.h:0},t:Date.now()});return}
 if(m.t==='c'){const now=Date.now();c.ct=Math.min(3,(c.ct===undefined?3:c.ct)+(now-(c.cl||now))/1200);c.cl=now;if(c.ct<1){send(c,{t:'err',m:'rate'});return}c.ct--;const txt=String(m.m||'').replace(/[\u0000-\u001f<>]/g,'').trim().slice(0,120);if(!txt)return;const pl=players.get(c.id),o={t:'chat',id:c.id,n:pl?pl.d.n:'Игрок',m:txt,ts:now};chatLog.push(o);if(chatLog.length>20)chatLog.shift();broadcast(o);return}
 if(m.t==='tag'){const now=Date.now();c.tok=Math.min(5,c.tok+(now-c.tt)/2000);c.tt=now;if(c.tok<1){send(c,{t:'err',m:'rate'});return}if(!okTag(m.d)){send(c,{t:'err',m:'bad'});return}c.tok--;
  let id=/^t[a-z0-9]{6,24}$/.test(String(m.id))?m.id:'t'+now.toString(36)+Math.random().toString(36).slice(2,6);if(tags.some(x=>x.id===id))id='t'+now.toString(36)+Math.random().toString(36).slice(2,8);
  const d={x:+m.d.x.toFixed(2),y:+m.d.y.toFixed(2),z:+m.d.z.toFixed(2),nx:+m.d.nx.toFixed(2),nz:+m.d.nz.toFixed(2),w:+m.d.w.toFixed(2),h:+m.d.h.toFixed(2),img:m.d.img,t:now};
  tags.push({id,d});rpush(['HSET',HKEY,id,JSON.stringify({id,d})]);while(tags.length>MAX_TAGS){const o=tags.shift();rpush(['HDEL',HKEY,o.id]);broadcast({t:'tagdel',id:o.id})}dirty=true;broadcast({t:'tag',id,d})}}
setInterval(()=>{const now=Date.now();players.forEach((v,k)=>{if(now-v.t>6000)players.delete(k)});if(players.size<1&&clients.size<2)return;
 const all=[];players.forEach((v,k)=>all.push({id:k,d:v.d}));clients.forEach(c=>{const list=all.filter(p=>p.id!==c.id);send(c,{t:'peers',list},true)})},100);
setInterval(()=>{clients.forEach(c=>{if(!c.alive){c.socket.destroy();return}c.alive=false;if(!c.socket.destroyed)c.socket.write(frame(9,Buffer.alloc(0)))})},30000);
server.listen(PORT,()=>{console.log('MDG server on :'+PORT+', tags: '+tags.length);rload()});
