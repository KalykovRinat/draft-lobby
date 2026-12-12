const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');
const {WebSocketServer}=require('ws');
const PUB=path.join(__dirname,'public');
const MIME={'.html':'text/html;charset=utf-8','.jpg':'image/jpeg','.json':'application/json'};
const N=41;
const TURN_MS=60*1000;
// b = команда 1, r = команда 2; b/p = бан/пик
const ORDER=['bb1','rb1','bb2','rb2','bp1','rp1','rp2','bp2','rb3','bb3','rb4','bb4','rp3','bp3','bp4','rp4'];
const clean=(v,n)=>String(v==null?'':v).trim().slice(0,n);
// fp = команда, которая ходит первой (b или r). Порядок ходов зеркалится, если первой ходит r.
const seq=S=>S.fp==='r'?ORDER.map(k=>(k[0]==='b'?'r':'b')+k.slice(1)):ORDER;
const init=(team,roster)=>{const S={s:{},n:{},team:team||{b:'Синие',r:'Красные'},roster:roster||{b:[],r:[]},fp:'b',prev:{b:[null,null,null,null],r:[null,null,null,null]},a:ORDER[0],h:[],started:false,clock:{endsAt:0,expired:false}};return S};
const resetClock=S=>{S.clock={endsAt:S.started&&S.a?Date.now()+TURN_MS:0,expired:false}};

const srv=http.createServer((q,r)=>{
  let p=decodeURIComponent(q.url.split('?')[0]);if(p==='/')p='/index.html';
  const f=path.join(PUB,path.normalize(p));
  if(!f.startsWith(PUB)||!fs.existsSync(f)||fs.statSync(f).isDirectory()){r.writeHead(404);return r.end('404')}
  r.writeHead(200,{'Content-Type':MIME[path.extname(f)]||'application/octet-stream','Cache-Control':p.endsWith('.html')?'no-cache':'public,max-age=86400'});
  fs.createReadStream(f).pipe(r);
});
const wss=new WebSocketServer({server:srv});
const lobbies=new Map();
const rnd=n=>[...crypto.randomBytes(n)].map(b=>'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'[b%32]).join('');
const send=(w,o)=>{if(w.readyState===1)w.send(JSON.stringify(o))};
const bcast=L=>{L.t=Date.now();for(const w of L.c)send(w,{t:'state',S:L.S,role:w.role})};
const nextFree=(S,from)=>{const q=seq(S),i=q.indexOf(from);return q.slice(i+1).concat(q).find(k=>S.s[k]==null)||null};

wss.on('connection',ws=>{
  ws.alive=true;ws.on('pong',()=>ws.alive=true);
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw)}catch(e){return}
    if(m.t==='create'){
      let code;do{code=rnd(5)}while(lobbies.has(code));
      const tok={admin:rnd(12),host:rnd(12),b:rnd(12),r:rnd(12)};
      const team={b:clean(m.team&&m.team.b,32)||'Синие',r:clean(m.team&&m.team.r,32)||'Красные'};
      const roster={b:[],r:[]};
      for(const side of ['b','r']){const a=m.roster&&m.roster[side];if(Array.isArray(a))roster[side]=a.map(x=>clean(x,24)).filter(Boolean).slice(0,4)}
      lobbies.set(code,{tok,S:init(team,roster),c:new Set(),t:Date.now(),chat:[]});
      return send(ws,{t:'created',code,tok});
    }
    if(m.t==='join'){
      const L=lobbies.get(String(m.l||'').toUpperCase());
      if(!L)return send(ws,{t:'error',m:'Лобби не найдено'});
      ws.L=L;L.c.add(ws);
      ws.role=m.k===L.tok.admin?'admin':m.k===L.tok.host?'host':m.k===L.tok.b?'b':m.k===L.tok.r?'r':'view';
      send(ws,{t:'state',S:L.S,role:ws.role,tok:ws.role==='admin'?L.tok:undefined});
      if(ws.role!=='view')send(ws,{t:'chat_hist',a:L.chat});
      return;
    }
    const L=ws.L;if(!L)return;
    const S=L.S,role=ws.role,admin=role==='admin',host=role==='host',conductor=admin||host;
    if(m.t==='begin'&&!S.started&&S.a&&(conductor||role===S.a[0])){
      S.started=true;resetClock(S);
    }else if(m.t==='pick'){
      const h=m.hero;
      if(!S.started||!Number.isInteger(h)||h<0||h>=N||!S.a)return;
      if(!conductor&&role!==S.a[0])return;
      if(Object.values(S.s).includes(h))return;
      S.s[S.a]=h;S.h.push(S.a);S.a=nextFree(S,S.a);resetClock(S);
    }else if(m.t==='active'&&conductor&&ORDER.includes(m.k)){S.a=m.k;resetClock(S)}
    else if(m.t==='clear'&&conductor&&ORDER.includes(m.k)){delete S.s[m.k];S.h=S.h.filter(z=>z!==m.k);S.a=m.k;resetClock(S)}
    else if(m.t==='undo'&&conductor){const k=S.h.pop();if(k){delete S.s[k];S.a=k;resetClock(S)}}
    else if(m.t==='reset'&&conductor){const{n,team,prev,roster,fp}=S;L.S=init(team,roster);L.S.n=n;L.S.prev=prev;L.S.fp=fp;L.S.a=seq(L.S)[0]}
    else if(m.t==='fp'&&!S.started&&(m.v==='b'||m.v==='r')&&(conductor||role===m.v)){S.fp=m.v;S.a=seq(S)[0]}
    else if(m.t==='chat'&&role!=='view'){
      const text=clean(m.text,300);if(!text)return;
      const msg={r:role,x:text,ts:Date.now()};L.chat.push(msg);if(L.chat.length>200)L.chat.shift();
      for(const w of L.c)if(w.role!=='view')send(w,{t:'chat',m:msg});
      return;
    }
    else if(m.t==='add_time'&&conductor&&S.started&&S.a){
      S.clock={endsAt:Math.max(Date.now(),S.clock.endsAt)+TURN_MS,expired:false};
    }
    else if(m.t==='nick'&&ORDER.includes(m.k)&&(admin||m.k[0]===role)){S.n[m.k]=String(m.v||'').slice(0,24)}
    else if(m.t==='team'&&admin&&(m.k==='b'||m.k==='r')){S.team[m.k]=String(m.v||'').trim().slice(0,32)|| (m.k==='b'?'Синие':'Красные')}
    else if(m.t==='prev_pick'&&admin&&(m.k==='b'||m.k==='r')&&Number.isInteger(m.i)&&m.i>=0&&m.i<4&&Number.isInteger(m.hero)&&m.hero>=0&&m.hero<N){S.prev[m.k][m.i]=m.hero}
    else if(m.t==='prev_clear'&&admin&&(m.k==='b'||m.k==='r')&&Number.isInteger(m.i)&&m.i>=0&&m.i<4){S.prev[m.k][m.i]=null}
    else if(m.t==='rehost'&&admin){
      L.tok.host=rnd(12);
      for(const client of L.c)if(client.role==='host')client.role='view';
      bcast(L);
      return send(ws,{t:'host',k:L.tok.host});
    }
    else return;
    bcast(L);
  });
  ws.on('close',()=>{if(ws.L)ws.L.c.delete(ws)});
});
setInterval(()=>{for(const w of wss.clients){if(!w.alive){w.terminate();continue}w.alive=false;w.ping()}},30000);
setInterval(()=>{for(const L of lobbies.values())if(L.S.started&&L.S.a&&L.S.clock.endsAt&&!L.S.clock.expired&&Date.now()>=L.S.clock.endsAt){L.S.clock.expired=true;bcast(L)}},1000);
setInterval(()=>{for(const[c,L]of lobbies)if(!L.c.size&&Date.now()-L.t>12*3600e3)lobbies.delete(c)},600000);
const PORT=process.env.PORT||3000;
srv.listen(PORT,()=>console.log('Draft lobby: http://localhost:'+PORT));
