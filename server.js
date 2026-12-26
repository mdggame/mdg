// MDG — сервер: аккаунты, общие теги, мультиплеер, чат. Без зависимостей (нужен только Node.js 18+).
const http=require('http'),fs=require('fs'),path=require('path'),zlib=require('zlib'),crypto=require('crypto');
const PORT=+process.env.PORT||3000,DATA=process.env.DATA_DIR||path.join(__dirname,'data'),ADMIN=process.env.ADMIN_KEY||'';
const MAX_TAGS=1200,SEND_TAGS=250,MAX_IMG=120000,MAX_MSG=200*1024,MAX_CLIENTS=300,PER_IP=10,GUID='258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
fs.mkdirSync(DATA,{recursive:true});
const TF=path.join(DATA,'tags.json'),UF=path.join(DATA,'users.json');
let tags=[],users={};
try{tags=JSON.parse(fs.readFileSync(TF,'utf8'));if(!Array.isArray(tags))tags=[]}catch(e){}
try{users=JSON.parse(fs.readFileSync(UF,'utf8'));if(!users||typeof users!=='object'||Array.isArray(users))users={}}catch(e){}
let dirty=false,udirty=false;
function save(){if(dirty){dirty=false;fs.writeFile(TF+'.tmp',JSON.stringify(tags),e=>{if(!e)fs.rename(TF+'.tmp',TF,()=>{})})}if(udirty){udirty=false;fs.writeFile(UF+'.tmp',JSON.stringify(users),e=>{if(!e)fs.rename(UF+'.tmp',UF,()=>{})})}}
setInterval(save,5000);process.on('SIGTERM',()=>{try{fs.writeFileSync(TF,JSON.stringify(tags));fs.writeFileSync(UF,JSON.stringify(users))}catch(e){}process.exit(0)});
// ---------- внешняя база (Upstash Redis, бесплатно): теги и аккаунты переживают перезапуск и сон сервера ----------
const RURL=(process.env.UPSTASH_REDIS_REST_URL||'').replace(/\/$/,''),RTOK=process.env.UPSTASH_REDIS_REST_TOKEN||'',HT='mdg:tags',HU='mdg:users';
async function rcmd(c){const r=await fetch(RURL,{method:'POST',headers:{Authorization:'Bearer '+RTOK,'Content-Type':'application/json'},body:JSON.stringify(c)});if(!r.ok)throw new Error('redis http '+r.status);const j=await r.json();if(j.error)throw new Error(j.error);return j.result}
const rq=[];let rbusy=false;
function rpush(c){if(!RURL)return;rq.push(c);rrun()}
async function rrun(){if(rbusy)return;rbusy=true;while(rq.length){try{await rcmd(rq[0]);rq.shift()}catch(e){console.error('redis write failed:',e.message);if(rq.length>800)rq.splice(0,rq.length-800);await new Promise(r=>setTimeout(r,3000))}}rbusy=false}
async function rscan(key){let cur='0',out=[];do{const r=await rcmd(['HSCAN',key,cur,'COUNT','20']);cur=String(r[0]);const a=r[1]||[];for(let i=0;i<a.length;i+=2){try{out.push([a[i],JSON.parse(a[i+1])])}catch(e){}}}while(cur!=='0');return out}
async function rload(){if(!RURL){console.log('Внешняя база НЕ задана: теги и аккаунты хранятся в файле и пропадут при перезапуске на бесплатном хостинге.');return}
 try{const got=(await rscan(HT)).map(x=>x[1]).filter(o=>o&&o.id&&o.d),have=new Set(tags.map(x=>x.id)),add=got.filter(x=>!have.has(x.id));
  tags=tags.concat(add).sort((a,b)=>(a.d.t||0)-(b.d.t||0));while(tags.length>MAX_TAGS){const o=tags.shift();rpush(['HDEL',HT,o.id])}dirty=true;add.forEach(x=>broadcast({t:'tag',id:x.id,d:x.d}));
  tags.forEach(x=>{if(!got.some(g=>g.id===x.id))rpush(['HSET',HT,x.id,JSON.stringify(x)])});
  const us=await rscan(HU);us.forEach(([k,u])=>{if(u&&u.key&&u.hash)users[k]=u});Object.keys(users).forEach(k=>{if(!us.some(x=>x[0]===k))rpush(['HSET',HU,k,JSON.stringify(users[k])])});udirty=true;
  console.log('redis: загружено тегов',got.length,', аккаунтов',us.length)}catch(e){console.error('redis load failed:',e.message)}}
const upend=new Set();
function usave(u,now){udirty=true;if(now)rpush(['HSET',HU,u.key,JSON.stringify(u)]);else upend.add(u.key)}
setInterval(()=>{upend.forEach(k=>{if(users[k])rpush(['HSET',HU,k,JSON.stringify(users[k])])});upend.clear()},60000);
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
 if(u.pathname==='/status'){res.writeHead(200,{'Content-Type':'application/json; charset=utf-8'});return res.end(JSON.stringify({persist:RURL?'внешняя база (Upstash): данные сохраняются':'ФАЙЛ: данные пропадут при перезапуске на бесплатном хостинге',tags:tags.length,users:Object.keys(users).length,online:players.size},null,1))}
 if(ADMIN&&u.searchParams.get('key')===ADMIN){
  if(u.pathname==='/admin/clear'){tags=[];dirty=true;save();rpush(['DEL',HT]);broadcast({t:'clear'});res.writeHead(200);return res.end('cleared')}
  if(u.pathname==='/admin/del'){const id=u.searchParams.get('id');const n=tags.length;tags=tags.filter(x=>x.id!==id);dirty=true;rpush(['HDEL',HT,id]);broadcast({t:'tagdel',id});res.writeHead(200);return res.end('deleted '+(n-tags.length))}
  if(u.pathname==='/admin/export'){res.writeHead(200,{'Content-Type':'application/json; charset=utf-8','Content-Disposition':'attachment; filename=mdg-backup.json'});return res.end(JSON.stringify({tags,users}))}
  if(u.pathname==='/admin/stats'){res.writeHead(200,{'Content-Type':'application/json'});return res.end(JSON.stringify({tags:tags.length,users:Object.keys(users).length,players:players.size}))}}
 res.writeHead(404);res.end('not found')});
// ---------- websocket (минимальная реализация RFC 6455) ----------
const clients=new Set(),players=new Map(),ipCount={};let nextId=1;
function frame(op,p){const n=p.length;let h;if(n<126)h=Buffer.from([128|op,n]);else if(n<65536){h=Buffer.alloc(4);h[0]=128|op;h[1]=126;h.writeUInt16BE(n,2)}else{h=Buffer.alloc(10);h[0]=128|op;h[1]=127;h.writeUInt32BE(0,2);h.writeUInt32BE(n,6)}return Buffer.concat([h,p])}
function send(c,o,droppable){if(c.socket.destroyed||!c.ok)return;if(droppable&&c.socket.writableLength>262144)return;c.socket.write(frame(1,Buffer.from(typeof o==='string'?o:JSON.stringify(o))))}
function broadcast(o,except){const s=JSON.stringify(o);clients.forEach(c=>{if(c!==except&&c.auth)send(c,s)})}
server.on('upgrade',(req,socket)=>{
 const key=req.headers['sec-websocket-key'],ip=((req.headers['x-forwarded-for']||'').split(',')[0].trim())||req.socket.remoteAddress||'?';
 if(!key||String(req.headers.upgrade).toLowerCase()!=='websocket'||clients.size>=MAX_CLIENTS||(ipCount[ip]||0)>=PER_IP){socket.destroy();return}
 const acc=crypto.createHash('sha1').update(key+GUID).digest('base64');
 socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+acc+'\r\n\r\n');socket.setNoDelay(true);
 const c={socket,id:'p'+(nextId++),ip,buf:Buffer.alloc(0),frag:null,fragLen:0,alive:true,ok:true,tok:5,tt:Date.now(),auth:false,guest:false,user:null,name:'Игрок'};
 ipCount[ip]=(ipCount[ip]||0)+1;clients.add(c);
 socket.on('data',d=>{c.buf=Buffer.concat([c.buf,d]);if(c.buf.length>MAX_MSG*2){socket.destroy();return}try{parse(c)}catch(e){socket.destroy()}});
 const drop=()=>{if(!clients.has(c))return;clients.delete(c);players.delete(c.id);c.ok=false;ipCount[ip]=Math.max(0,(ipCount[ip]||1)-1);if(c.user&&users[c.user]){upend.delete(c.user);usave(users[c.user],true)}};
 socket.on('close',drop);socket.on('end',drop);socket.on('error',()=>{});
 send(c,{t:'hello',id:c.id})});
function parse(c){for(;;){const b=c.buf;if(b.length<2)return;const fin=!!(b[0]&128),op=b[0]&15,mk=!!(b[1]&128);let len=b[1]&127,off=2;
 if(len===126){if(b.length<4)return;len=b.readUInt16BE(2);off=4}else if(len===127){if(b.length<10)return;if(b.readUInt32BE(2)){c.socket.destroy();return}len=b.readUInt32BE(6);off=10}
 if(len>MAX_MSG||!mk){c.socket.destroy();return}
 const end=off+4+len;if(b.length<end)return;const m=b.subarray(off,off+4),pl=Buffer.from(b.subarray(off+4,end));for(let i=0;i<pl.length;i++)pl[i]^=m[i&3];c.buf=b.subarray(end);
 if(op===8){c.socket.end(frame(8,Buffer.alloc(0)));return}
 if(op===9){c.socket.write(frame(10,pl));continue}
 if(op===10){c.alive=true;continue}
 if(op===1||op===0){if(op===1){c.frag=[];c.fragLen=0}if(!c.frag)continue;c.frag.push(pl);c.fragLen+=pl.length;if(c.fragLen>MAX_MSG){c.socket.destroy();return}if(fin){const s=Buffer.concat(c.frag).toString('utf8');c.frag=null;onMsg(c,s)}}}}
// ---------- аккаунты ----------
const authRate={};
function rateOk(ip){const now=Date.now(),a=(authRate[ip]=(authRate[ip]||[]).filter(t=>now-t<60000));if(a.length>=12)return false;a.push(now);return true}
const ukey=n=>String(n).toLowerCase().replace(/ё/g,'е');
const NAME_RE=/^[A-Za-zА-Яа-яЁё0-9_\-. ]{3,16}$/;
const badName=n=>!NAME_RE.test(n)||n!==n.trim()||/\s{2}/.test(n)||/admin|админ|модер|moder|mdg/i.test(n);
const pwHash=(pw,salt)=>crypto.scryptSync(pw,Buffer.from(salt,'hex'),32).toString('hex');
const sha=s=>crypto.createHash('sha256').update(s).digest('hex');
const eq=(a,b)=>{const x=Buffer.from(a),y=Buffer.from(b);return x.length===y.length&&crypto.timingSafeEqual(x,y)};
function authErr(c,m){send(c,{t:'autherr',m})}
function authOk(c,u,tok){c.auth=true;c.guest=false;c.user=u.key;c.name=u.name;
 clients.forEach(o=>{if(o!==c&&o.user===u.key){send(o,{t:'kicked'});o.socket.destroy()}});
 u.last=Date.now();usave(u,false);send(c,{t:'authok',n:u.name,tok:tok||null,p:u.profile||null,kind:'user'});sendInit(c)}
function sendInit(c){chatLog.slice(-8).forEach(o=>send(c,o));let i=Math.max(0,tags.length-SEND_TAGS);const step=()=>{let n=0;while(i<tags.length&&n<10){send(c,{t:'tag',id:tags[i].id,d:tags[i].d});i++;n++}if(i<tags.length&&c.ok)setTimeout(step,15)};step()}
function doAuth(c,m){
 if(!rateOk(c.ip))return authErr(c,'rate');
 const mode=m.mode;
 if(mode==='guest'){c.auth=true;c.guest=true;c.user=null;c.name='Гость'+(1000+Math.floor(Math.random()*9000));send(c,{t:'authok',n:c.name,tok:null,p:null,kind:'guest'});sendInit(c);return}
 const n=String(m.n||'').trim(),pw=String(m.pw||''),key=ukey(n);
 if(mode==='reg'){
  if(badName(n))return authErr(c,'badname');if(pw.length<4||pw.length>40)return authErr(c,'badpw');if(users[key])return authErr(c,'taken');
  if(Object.keys(users).length>=20000)return authErr(c,'full');
  const salt=crypto.randomBytes(16).toString('hex'),tok=crypto.randomBytes(24).toString('hex'),u={key,name:n,salt,hash:pwHash(pw,salt),tk:[sha(tok)],created:Date.now(),last:Date.now(),profile:null};
  users[key]=u;usave(u,true);authOk(c,u,tok);return}
 const u=users[key];
 if(mode==='login'){if(!u||!eq(pwHash(pw,u.salt),u.hash))return authErr(c,'bad');const tok=crypto.randomBytes(24).toString('hex');u.tk=(u.tk||[]).concat(sha(tok)).slice(-5);usave(u,true);authOk(c,u,tok);return}
 if(mode==='token'){if(!u||!(u.tk||[]).some(h=>eq(h,sha(String(m.tok||'')))))return authErr(c,'badtoken');authOk(c,u,null);return}
 authErr(c,'bad')}
// ---------- сообщения ----------
const num=(v,a,b)=>typeof v==='number'&&isFinite(v)&&v>=a&&v<=b;
function okTag(d){return d&&num(d.x,-3000,3000)&&num(d.z,-3000,3000)&&num(d.y,-20,80)&&num(d.nx,-1.01,1.01)&&num(d.nz,-1.01,1.01)&&num(d.w,.2,8)&&num(d.h,.2,8)&&typeof d.img==='string'&&d.img.length<=MAX_IMG&&/^data:image\/png;base64,[A-Za-z0-9+\/=]+$/.test(d.img)}
function onMsg(c,s){let m;try{m=JSON.parse(s)}catch(e){return}if(!m||typeof m!=='object')return;
 if(m.t==='ping'){send(c,{t:'pong',c:+m.c||0,s:Date.now()});return}
 if(m.t==='auth'){doAuth(c,m);return}
 if(!c.auth)return;
 if(m.t==='p'){const d=m.d||{};if(!num(d.x,-3000,3000)||!num(d.z,-3000,3000))return;players.set(c.id,{d:{x:d.x,y:num(d.y,-20,80)?d.y:0,z:d.z,a:num(d.a,-10,10)?d.a:0,n:c.name,h:num(d.h,0,360)?d.h:0,k:num(d.k,0,255)?(d.k|0):0,hd:num(d.hd,0,15)?(d.hd|0):0,xk:num(d.xk,0,255)?(d.xk|0):0,it:(typeof d.it==='string'&&/^[jeamnrk]$/.test(d.it))?d.it:'',sp:d.sp?1:0},t:Date.now()});return}
 if(m.t==='save'){if(c.guest||!c.user)return;const now=Date.now();if(now-(c.sv||0)<4000)return;c.sv=now;if(!m.p||typeof m.p!=='object'||Array.isArray(m.p))return;const js=JSON.stringify(m.p);if(js.length>6000)return;const u=users[c.user];if(!u)return;u.profile=JSON.parse(js);u.last=now;usave(u,false);return}
 if(m.t==='c'){if(c.guest){send(c,{t:'err',m:'guest'});return}const now=Date.now();c.ct=Math.min(3,(c.ct===undefined?3:c.ct)+(now-(c.cl||now))/1200);c.cl=now;if(c.ct<1){send(c,{t:'err',m:'rate'});return}c.ct--;const txt=String(m.m||'').replace(/[\u0000-\u001f<>]/g,'').trim().slice(0,120);if(!txt)return;const o={t:'chat',id:c.id,n:c.name,m:txt,ts:now};chatLog.push(o);if(chatLog.length>20)chatLog.shift();broadcast(o);return}
 if(m.t==='tag'){if(c.guest){send(c,{t:'err',m:'guest'});return}const now=Date.now();c.tok=Math.min(5,c.tok+(now-c.tt)/2000);c.tt=now;if(c.tok<1){send(c,{t:'err',m:'rate'});return}if(!okTag(m.d)){send(c,{t:'err',m:'bad'});return}c.tok--;
  let id=/^t[a-z0-9]{6,24}$/.test(String(m.id))?m.id:'t'+now.toString(36)+Math.random().toString(36).slice(2,6);if(tags.some(x=>x.id===id))id='t'+now.toString(36)+Math.random().toString(36).slice(2,8);
  const d={x:+m.d.x.toFixed(2),y:+m.d.y.toFixed(2),z:+m.d.z.toFixed(2),nx:+m.d.nx.toFixed(2),nz:+m.d.nz.toFixed(2),w:+m.d.w.toFixed(2),h:+m.d.h.toFixed(2),img:m.d.img,t:now,by:c.name};
  tags.push({id,d});rpush(['HSET',HT,id,JSON.stringify({id,d})]);while(tags.length>MAX_TAGS){const o=tags.shift();rpush(['HDEL',HT,o.id]);broadcast({t:'tagdel',id:o.id})}dirty=true;broadcast({t:'tag',id,d})}}
setInterval(()=>{const now=Date.now();players.forEach((v,k)=>{if(now-v.t>6000)players.delete(k)});if(players.size<1&&clients.size<2)return;
 const all=[];players.forEach((v,k)=>all.push({id:k,d:v.d}));clients.forEach(c=>{if(!c.auth)return;send(c,{t:'peers',list:all.filter(p=>p.id!==c.id)},true)})},100);
setInterval(()=>{clients.forEach(c=>{if(!c.alive){c.socket.destroy();return}c.alive=false;if(!c.socket.destroyed)c.socket.write(frame(9,Buffer.alloc(0)))})},30000);
server.listen(PORT,()=>{console.log('MDG server on :'+PORT+', теги: '+tags.length+', аккаунтов: '+Object.keys(users).length);rload()});
