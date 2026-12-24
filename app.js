{
/* İsim Şehir · Canlı. Oyun kuralları ../isim/motor.js dosyasında.
   Asıl yol: oyun Aile Oyun Salonu sunucusunda çalışır (ortak/baglan.js). Sunucuya ulaşılamazsa yedek yol:
   Oda sahibinin tarayıcısı oyunu yönetir; herkes ücretsiz, herkese açık bir MQTT sunucusu üzerinden haberleşir.
   Cevapları oda sahibinin tarayıcısında Türkçe sözlük ve oyuncuların oyları belirler. */
const $=s=>document.querySelector(s);
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const COLORS=['#e8452c','#1fae6a','#2f6fe0','#9b3fd6','#f08c00','#0aa3b5','#d6336c','#5c7cfa','#2b8a3e','#e67700'];
const col=s=>{let h=0;for(const ch of String(s))h=(h*31+ch.charCodeAt(0))>>>0;return COLORS[h%COLORS.length]};
const av=n=>`<span class="av" style="background:${col(n)}">${esc(String(n).charAt(0).toLocaleUpperCase('tr-TR'))}</span>`;
const{Host,CATS,PRESETS,HAT,tr,fold,clean,norm,key}=MOTOR.isim(()=>fetch('../isim/dict.json?v=5',{cache:'force-cache'}).then(r=>r.json()));
const ALL=Object.keys(CATS);
let BROKERS=['wss://mqtt.eclipseprojects.io:443/mqtt','wss://broker.hivemq.com:8884/mqtt','wss://broker.emqx.io:8084/mqtt','wss://test.mosquitto.org:8081'];
{const q=new URLSearchParams(location.search).get('brokers');if(q&&/^ws:\/\/localhost/.test(q))BROKERS=q.split(',')}
const PREFIX='isimsehir-canli/v1/';
const rid=n=>Array.from(crypto.getRandomValues(new Uint8Array(n)),b=>'ABCDEFGHJKLMNPRSTUVYZ23456789'[b%29]).join('');
const pidGen=()=>Array.from(crypto.getRandomValues(new Uint8Array(10)),b=>b.toString(36).padStart(2,'0')).join('').slice(0,14);
const LS={get(k,d){try{const v=localStorage.getItem(k);return v==null?d:JSON.parse(v)}catch(e){return d}},set(k,v){try{localStorage.setItem(k,JSON.stringify(v))}catch(e){}}};
function catName(id,st){if(CATS[id])return CATS[id];const c=((st||S||{}).settings||{}).custom||[];const f=c.find(x=>x.id===id);return f?f.name:'Kategori'}

/* ================= ses kapatma ve oda rozeti ================= */
const IKN=window.IKON||{};function muteLbl(){const m=muted();$('#mute').innerHTML=m?(IKN.sesKapali||'🔇'):(IKN.sesAcik||'🔊');$('#mute').setAttribute('aria-label',m?'Sesi aç':'Sesi kapat')}
muteLbl();$('#mute').addEventListener('click',()=>{try{localStorage.setItem('aos_mute',muted()?'0':'1')}catch(e){}muteLbl()});
document.querySelectorAll('.ik[data-ik]').forEach(e=>{e.innerHTML=IKN[e.dataset.ik]||''});$('#hostpin').innerHTML=(IKN.kilit||'')+'Oda sahibisin: oyun bitene kadar bu sayfa açık kalsın';
/* ================= büyük yazı ================= */
if(LS.get('is2_big',false))document.body.classList.add('big');
$('#bigtxt').addEventListener('click',()=>{const on=document.body.classList.toggle('big');LS.set('is2_big',on);$('#bigtxt').textContent=on?'A−':'A+'});
if(document.body.classList.contains('big'))$('#bigtxt').textContent='A−';

/* ================= oturum ================= */
let sess=LS.get('is2_sess',null);
const saveSess=()=>LS.set('is2_sess',sess);
$('#nick').value=LS.get('is_nick','')||'';
const qp=new URLSearchParams(location.search);
const qCode=(qp.get('oda')||'').toUpperCase().replace(/[^A-Z0-9]/g,'').slice(0,6);
const qB=Math.min(BROKERS.length-1,Math.max(0,parseInt(qp.get('b')||'0',10)||0));
const testBroker=qp.get('broker');
if(qCode){$('#code').value=qCode;$('#b-create').style.display='none';$('#b-join').textContent='Oyuna katıl'}

/* ================= bağlantı ================= */
let offAt=0;let client=null,brokerIdx=0,S=null,stateAt=0,offset=0,builtRound=-1,tab=null,lastPhase=null,joinTimer=null,topics=null,helloT=null;
function addScript(src){return new Promise((res,rej)=>{const s=document.createElement('script');s.src=src;s.onload=()=>window.mqtt?res():rej();s.onerror=rej;document.head.appendChild(s)})}
async function loadLib(){if(window.mqtt)return;for(const u of['https://unpkg.com/mqtt@5.16.1/dist/mqtt.min.js','mqtt.min.js']){try{await addScript(u);return}catch(e){}}throw new Error('lib')}
function connectTo(url){return new Promise((res,rej)=>{const c=mqtt.connect(url,{clientId:'is_'+pidGen(),clean:true,reconnectPeriod:2000,connectTimeout:7000,keepalive:30});let done=false;const t=setTimeout(()=>{if(!done){done=true;c.end(true);rej(new Error('timeout'))}},8000);c.once('connect',()=>{if(done)return;done=true;clearTimeout(t);res(c)});c.once('error',e=>{if(done)return;done=true;clearTimeout(t);c.end(true);rej(e)})})}
async function connect(order){await loadLib();if(testBroker){client=await connectTo(testBroker);brokerIdx=0;return}let last;for(const i of order){try{client=await connectTo(BROKERS[i]);brokerIdx=i;return}catch(e){last=e}}throw last||new Error('no broker')}
const T=code=>({state:PREFIX+code+'/state',inbox:PREFIX+code+'/in',fx:PREFIX+code+'/fx',to:pid=>PREFIX+code+'/to/'+pid});
function pub(topic,obj,retain){const s=JSON.stringify(obj);if(client)try{client.publish(topic,s,{qos:1,retain:!!retain})}catch(e){}
  if(H&&mirrors.length&&topics&&topic!==topics.inbox)mirrors.forEach(m=>{if(m.c&&m.c.connected)try{m.c.publish(topic,s,{qos:1,retain:!!retain})}catch(e){}})}
/* Oda sahibi odayı tüm sunucularda birden açar: bir oyuncunun bağlantısı bir sunucuda reddedilirse (ör. aynı evden çok bağlantı) diğerinden girer */
let mirrors=[],mirCode=null;
function mirrorOk(){return H&&topics&&sess&&!testBroker}
function openMirrors(){if(!mirrorOk())return;if(mirCode!==topics.inbox){closeMirrors();mirCode=topics.inbox}const tp=topics;
  BROKERS.forEach((url,i)=>{if(i===brokerIdx||mirrors.some(m=>m.i===i))return;const m={i,c:null};mirrors.push(m);
    connectTo(url).then(c=>{if(!mirrors.includes(m)||topics!==tp){try{c.end(true)}catch(e){}return}m.c=c;const sub=()=>c.subscribe([tp.inbox,tp.fx],{qos:1});sub();
      c.on('message',(t,buf)=>{if(!mirrorOk()||topics!==tp)return;let x;try{x=JSON.parse(buf.toString())}catch(e){return}if(t===tp.inbox)H.onMsg(x);else if(t===tp.fx&&!x.rl&&x.pid!==sess.pid){onFx(x);relayFx(x,i)}});
      c.on('connect',()=>{if(mirrorOk()){sub();H.publish()}});if(mirrorOk())H.publish()}).catch(()=>{const k=mirrors.indexOf(m);if(k>=0)mirrors.splice(k,1)})})}
function closeMirrors(){mirrors.forEach(m=>{try{if(m.c){m.c.removeAllListeners();m.c.end(true)}}catch(e){}});mirrors=[];mirCode=null}
function relayFx(x,src){if(!topics)return;const s=JSON.stringify(Object.assign({},x,{rl:1}));if(src!==brokerIdx&&client)try{client.publish(topics.fx,s,{qos:0})}catch(e){}
  mirrors.forEach(m=>{if(m.i!==src&&m.c&&m.c.connected)try{m.c.publish(topics.fx,s,{qos:0})}catch(e){}})}
setInterval(()=>{if(mirrorOk())openMirrors();else if(mirrors.length&&!H)setTimeout(()=>{if(!H)closeMirrors()},2500)},4000);


/* ================= oyuncu tarafı ================= */
function attachClient(code){
  topics=T(code);
  client.subscribe([topics.state,topics.fx,topics.to(sess.pid)],{qos:1});
  /* yalnız kendi dinleyicilerimizi kaldır: kütüphanenin iç dinleyicileri silinirse yeniden bağlanınca abonelikler geri gelmiyor ve oyun donuyor */
  (client.__own||[]).forEach(([e,f])=>client.removeListener(e,f));client.__own=[];const on=(e,f)=>{client.__own.push([e,f]);client.on(e,f)};
  on('message',(t,buf,pk)=>{if(!topics||!sess)return;let m;try{m=JSON.parse(buf.toString())}catch(e){return}
    if(t===topics.state){if(H&&H.pid===sess.pid&&m&&m.hostPid===H.pid)return;onState(m,pk&&pk.retain)}
    else if(t===topics.fx){if(H){if(m&&m.rl)return;onFx(m);if(m&&m.pid!==sess.pid)relayFx(m,brokerIdx)}else onFx(m)}
    else if(t===topics.to(sess.pid)){if(m.t==='err'){wsBit();clearTimeout(joinTimer);$('#e-enter').textContent=m.msg;sess=null;saveSess();show('s-enter')}else if(m.t==='kicked')kicked();else if(m.t==='note'&&m.d&&m.d.toast)toast(m.d.toast);else if(m.t==='learn'&&CATS[m.c]){const L=LEARN[m.c]=LEARN[m.c]||{};if(m.a)L[m.k]=m.a;else delete L[m.k];LS.set('is2_learn',LEARN)}}
    else if(H&&t===topics.inbox)H.onMsg(m)});
  on('reconnect',()=>setConn('Bağlantı yeniden kuruluyor…'));on('offline',()=>{setConn('Bağlantı yeniden kuruluyor…');if(!discSince)discSince=Date.now()});on('close',()=>{if(!discSince)discSince=Date.now()});
  
  on('connect',()=>{discSince=0;setConn(null);if(H){client.subscribe(topics.inbox,{qos:1});H.publish()}sayHello();sendAnswers(true)});
  clearInterval(helloT);helloT=setInterval(()=>{sayHello();if(S&&S.phase==='play')sendAnswers(true)},6000);sayHello();
  $('#fxbar').classList.add('on');
}
/* telefon uykusundan sonra kütüphane kendiliğinden bağlanamazsa bağlantıyı sıfırdan kur */
let discSince=0,rebuilding=false;
/* sunucu bağlantısını bitir (odadan çıkınca) */
function wsBit(){if(client&&client.ws){const c=client;client=null;c.end()}}
async function rebuild(){if(client&&client.ws){client.tazele();return}if(rebuilding||!sess||!topics)return;rebuilding=true;setConn('Bağlantı yeniden kuruluyor…');const code=sess.code;
  try{try{client.removeAllListeners();client.end(true)}catch(e){}closeMirrors();await connect([brokerIdx,...BROKERS.map((_,i)=>i).filter(i=>i!==brokerIdx)]);if(sess&&sess.code===code){discSince=0;attachClient(code);setConn(null);if(H){client.subscribe(topics.inbox,{qos:1});H.publish()}if(S&&S.phase==='play')sendAnswers(true)}}
  catch(e){discSince=Date.now()}rebuilding=false}
setInterval(()=>{if(sess&&topics&&client&&!client.connected&&discSince&&Date.now()-discSince>6000)rebuild()},3000);
function sayHello(){if(sess&&topics&&!(H&&H.pid===sess.pid))pub(topics.inbox,{t:'hello',pid:sess.pid,nick:sess.nick})}
let connMsg=null;function setConn(msg){connMsg=msg;updConn()}
function updConn(){const b=$('#conn');let m=connMsg;if(!m&&S&&!H&&stateAt&&Date.now()-stateAt>15000&&S.phase!=='final'&&S.phase!=='lobby')m=sess&&sess.ws?'Sunucuya ulaşılamıyor, yeniden bağlanılıyor…':'Oda sahibine ulaşılamıyor, bekleniyor…';b.style.display=m?'block':'none';if(m)b.textContent=m}
function onState(m,ret){
  if(!m||!m.code)return;if(S&&!m.closed&&m.code===S.code&&m.hostPid===S.hostPid&&m.now&&S.now&&m.now<S.now)return;if(m.closed){if(sess&&m.code===sess.code&&!(H&&H.pid===sess.pid))roomClosed(sess.ws&&isHost()?'Odayı kapattın.':'Oda sahibi odayı kapattı. Yeni bir oyun için yeni oda kurulabilir.');return}
  const me_=m.ep||0;if(H&&H.pid===sess?.pid&&m.hostPid!==H.pid){const he=H.R.ep||0;if(me_>he||(me_===he&&m.hostPid>H.pid)){H.stop();H=null;closeMirrors();sess.host=false;saveSess();LS.set('is2_host',null);S=null;toast('Sen yokken odayı başka biri yönetmeye başladı. Oyuncu olarak devam ediyorsun.')}else return}else if(S&&m.code===S.code&&me_<(S.ep||0))return;
  if(H&&H.pid===sess.pid)offset=0;else if(m.now){const c=m.now-Date.now(),nh=!S||S.hostPid!==m.hostPid||!stateAt;if(nh&&!ret)offset=c;else if(nh)offset=c;else if(!ret&&c>offset)offset=c;else if(!ret&&Date.now()-offAt>20000){offset=c}if(!ret&&c>=offset)offAt=Date.now()}S=m;stateAt=Date.now();
  if(!S.players.some(p=>p.pid===sess.pid)){if(H)return;if(lastPhase)return kicked();return}
  clearTimeout(joinTimer);
  if(S.phase==='final')saveGame(S);
  render();
}
function kicked(){wsBit();sess=null;saveSess();S=null;lastPhase=null;show('s-enter');$('#e-enter').textContent='Odadan çıkarıldın.';$('#fxbar').classList.remove('on')}
function send(t,extra){if(!sess)return;const m=Object.assign({t,pid:sess.pid},extra||{});if(H&&H.pid===sess.pid)H.onMsg(m);else if(topics)pub(topics.inbox,m)}

/* ================= giriş ================= */
async function enter(create){
  const nick=clean($('#nick').value,16),code=$('#code').value.trim().toUpperCase().replace(/[^A-Z0-9]/g,'');
  const e=$('#e-enter');e.textContent='';e.style.color='';
  if(!nick){e.textContent='Önce bir takma ad yaz.';$('#nick').focus();return}
  if(!create&&!code){e.textContent='Oda kodunu yaz ya da yeni oda kur.';$('#code').focus();return}
  LS.set('is_nick',nick);
  $('#b-join').disabled=$('#b-create').disabled=true;e.textContent='Bağlanılıyor…';e.style.color='var(--mut)';
  /* önce oyun sunucusu; ulaşılamazsa ya da oda eski yöntemle kurulduysa yedek yol */
  if(window.Baglan&&Baglan.acik&&!testBroker){let kod=create?rid(5):code,r=null;
    for(let k=0;k<3;k++){const pid=!create&&sess&&sess.code===kod?sess.pid:pidGen();r=await Baglan.gir({oyun:'isim',code:kod,pid,nick,create,T});
      if(r.client){wsBit();client=r.client;S=null;H=null;stateAt=0;builtRound=-1;sess={code:kod,pid,nick,ws:1};saveSess();e.style.color='';e.textContent='';$('#b-join').disabled=$('#b-create').disabled=false;attachClient(kod);history.replaceState(null,'','?oda='+kod+(qp.get('sunucu')?'&sunucu='+qp.get('sunucu'):''));return}
      if(create&&r.kod==='dolu'){kod=rid(5);continue}break}
    if(r.msg&&r.kod!=='yok'){e.style.color='';e.textContent=r.msg;$('#b-join').disabled=$('#b-create').disabled=false;return}}
  try{if(!client)await connect(create?[0,1,2,3]:[qB,...[0,1,2,3].filter(i=>i!==qB)])}
  catch(err){e.style.color='';e.textContent='Oyun sunucusuna bağlanılamadı. İnternet bağlantını kontrol edip tekrar dene.'+(qp.get('debug')?' ['+String(err&&err.message||err)+']':'');$('#b-join').disabled=$('#b-create').disabled=false;return}
  e.style.color='';e.textContent='';$('#b-join').disabled=$('#b-create').disabled=false;
  const tb=testBroker?'&broker='+encodeURIComponent(testBroker):'';
  if(create){const c=rid(5);sess={code:c,pid:pidGen(),nick,host:true,b:brokerIdx};saveSess();H=new Host(c,sess.pid,nick,null,NET);attachClient(c);hostStart();history.replaceState(null,'','?oda='+c+'&b='+brokerIdx+tb)}
  else{const keep=sess&&sess.code===code?sess.pid:pidGen();sess={code,pid:keep,nick,b:brokerIdx};saveSess();attachClient(code);e.style.color='var(--mut)';e.textContent='Odaya katılınıyor…';
    joinTimer=setTimeout(()=>{e.style.color='';e.textContent=S?'Oda sahibine ulaşılamadı. Oda sahibinin sayfası açık mı?':'Bu kodla açık bir oda bulunamadı. Kodu ve linki kontrol et.'},9000);
    history.replaceState(null,'','?oda='+code+'&b='+brokerIdx+tb)}
}
$('#f-enter').addEventListener('submit',ev=>{ev.preventDefault();enter(false)});
$('#b-create').addEventListener('click',()=>enter(true));
/* açık odalar listesinden gelindiyse ve takma ad belliyse doğrudan gir */
if(qCode&&qp.get('gir')&&$('#nick').value&&!(sess&&sess.code===qCode))setTimeout(()=>enter(false),0);

/* ================= ODA SAHİBİ (oyun motoru) ================= */
let H=null,LEARN=LS.get('is2_learn',{})||{};
/* yedek yolda oda sahibinin tarayıcısı motoru bu bağlantıyla çalıştırır */
const NET={alive:h=>H===h,
  state(h,st){pub(T(h.code).state,st,true);LS.set('is2_host',h.R);onState(st)},
  to(pid,o){pub(T(sess.code).to(pid),o)},
  learn0:()=>LEARN,learn(){LS.set('is2_learn',LEARN)},
  closed(h){wake(false);const T0=T(h.code),ids=Object.keys(h.R.players),MC=mirrors.map(m=>m.c).filter(Boolean),c0=client;setTimeout(()=>{for(const c of[c0,...MC])try{c.publish(T0.state,'',{qos:1,retain:true});ids.forEach(id=>c.publish(T0.to(id),'',{qos:1,retain:true}))}catch(e){}},1500);LS.set('is2_host',null);H=null;roomClosed('Odayı kapattın.')}};
function hostStart(){client.subscribe(T(H.code).inbox,{qos:1});H.start();wake(true)}
/* sunucudaki odaya, bu telefonda birikmiş onaylı kelimeleri yolla (mesaj sınırına sığacak kadar) */
function learnOut(){const o={};let n=0;for(const c in LEARN){o[c]={};for(const k of Object.keys(LEARN[c]).slice(-150)){n+=k.length+LEARN[c][k].length*2+8;if(n>20000)return o;o[c][k]=LEARN[c][k]}}return o}
let wl=null;async function wake(on){try{if(on&&'wakeLock'in navigator)wl=await navigator.wakeLock.request('screen');else if(wl){wl.release();wl=null}}catch(e){}}
document.addEventListener('visibilitychange',()=>{if(document.visibilityState==='visible'){if(H){wake(true);H.beat()}if(S&&S.phase==='play')sendAnswers(true)}});

/* ================= lobi ================= */
const isHost=()=>S&&sess&&S.hostPid===sess.pid;
const link=()=>location.origin+location.pathname+'?oda='+(S?S.code:'')+(brokerIdx&&!(sess&&sess.ws)?'&b='+brokerIdx:'');
$('#b-copy').addEventListener('click',async e=>{const b=e.currentTarget;try{await navigator.clipboard.writeText(link());b.textContent='Kopyalandı!'}catch(err){b.textContent='Kopyalanamadı, aşağıdaki linki seç'}setTimeout(()=>b.textContent='Linki kopyala',2000)});
function roomClosed(msg){clearInterval(helloT);try{if(client&&topics)client.unsubscribe([topics.state,topics.fx,topics.inbox,topics.to(sess?sess.pid:'x')])}catch(e){}wsBit();sess=null;saveSess();S=null;lastPhase=null;topics=null;show('s-enter');$('#e-enter').textContent=msg||'Oda kapandı.';$('#fxbar').classList.remove('on');const b=$('#closebar');if(b)b.style.display='none'}
function leaveRoom(){if(!sess)return;if(H&&H.pid===sess.pid){if(!confirm('Odayı kapatmak istiyor musun? Herkes odadan çıkar.'))return;H.close()}else if(sess.ws&&isHost()){if(!confirm('Odayı kapatmak istiyor musun? Herkes odadan çıkar.'))return;send('close');setTimeout(()=>{if(sess)roomClosed('Odayı kapattın.')},1500)}else{send('bye');roomClosed('Odadan ayrıldın.')}}
$('#b-leave').addEventListener('click',leaveRoom);
setInterval(()=>{let b=$('#closebar');if(!S||!sess||S.phase!=='final'||!S.closeAt){if(b)b.style.display='none';return}
  if(!b){b=document.createElement('div');b.id='closebar';b.style.cssText='position:fixed;left:50%;bottom:14px;transform:translateX(-50%);z-index:65;display:none;align-items:center;gap:8px;background:rgba(15,35,28,.92);color:#fff;border-radius:999px;padding:6px 6px 6px 14px;font:700 13px Outfit,Nunito,sans-serif;box-shadow:0 8px 20px rgba(0,0,0,.35);max-width:calc(100% - 28px)';
    b.innerHTML='<span id="cb-t"></span><button id="cb-b" style="min-height:36px;border:0;border-radius:999px;background:#fbf5e9;color:#2a2622;font:800 13px Outfit,sans-serif;padding:0 12px;cursor:pointer;white-space:nowrap"></button>';document.body.appendChild(b);b.querySelector('#cb-b').onclick=leaveRoom}
  const left=Math.max(0,Math.ceil((S.closeAt-(Date.now()+offset))/1000));b.style.display='flex';b.querySelector('#cb-t').textContent=`Oyun bitti · oda ${Math.floor(left/60)}:${String(left%60).padStart(2,'0')} sonra kapanacak`;b.querySelector('#cb-b').textContent=isHost()?'Şimdi kapat':'Ayrıl'},1000);
function curSettings(){return{cats:[...document.querySelectorAll('#l-cats button.on')].map(b=>b.dataset.c),custom:(S.settings.custom||[]),time:+$('#l-time').value,rounds:+$('#l-rounds').value,stop:$('#l-stop').checked,easy:$('#l-easy').checked,surprise:$('#l-surprise').checked}}
function sendSettings(over){if(!isHost())return;send('settings',Object.assign(curSettings(),over||{}))}
$('#l-cats').addEventListener('click',e=>{const x=e.target.closest('[data-del]');if(x&&isHost()){const id=x.dataset.del;sendSettings({custom:S.settings.custom.filter(c=>c.id!==id),cats:curSettings().cats.filter(c=>c!==id)});return}
  const b=e.target.closest('button[data-c]');if(!b||!isHost())return;const on=document.querySelectorAll('#l-cats button.on').length;if(b.classList.contains('on')&&on<=3)return;if(!b.classList.contains('on')&&on>=10)return;b.classList.toggle('on');sendSettings()});
['#l-time','#l-rounds','#l-stop','#l-easy','#l-surprise'].forEach(s=>$(s).addEventListener('change',()=>sendSettings()));
$('#l-presets').addEventListener('click',e=>{const b=e.target.closest('[data-p]');if(!b||!isHost())return;const p=PRESETS[b.dataset.p];sendSettings({cats:p.cats.slice(),time:p.time,easy:p.easy,surprise:p.surprise})});
$('#l-addcat').addEventListener('submit',e=>{e.preventDefault();if(!isHost())return;const n=clean($('#l-newcat').value,20);if(!n)return;const cu=(S.settings.custom||[]);if(cu.length>=6){$('#l-newcat').value='';return}
  const id='c'+Math.floor(Math.random()*1e6);const cats=curSettings().cats;sendSettings({custom:cu.concat([{id,name:n}]),cats:cats.length<10?cats.concat([id]):cats});$('#l-newcat').value=''});
$('#b-start').addEventListener('click',()=>send('start',sess&&sess.ws?{learn:learnOut()}:{}));
$('#l-players').addEventListener('click',e=>{const k=e.target.closest('[data-kick]');if(k){send('kick',{target:k.dataset.kick});return}
  const x=e.target.closest('[data-ex]');if(x){const cur=(S.settings.extra||{})[x.dataset.ex]||0,nx={0:15,15:30,30:60,60:0}[cur];send('extra',{target:x.dataset.ex,sec:nx})}});
function renderLobby(){
  $('#l-code').textContent=S.code;$('#l-link').textContent=link();
  $('#b-wa').href='https://wa.me/?text='+encodeURIComponent('İsim Şehir oynuyoruz! Linke tıkla, takma adını yaz, katıl: '+link());
  $('#l-count').textContent=S.players.length+' oyuncu';const h=isHost(),ex=S.settings.extra||{};
  $('#l-exhint').textContent=h?'Çocuklara ya da büyüklere "Ek süre" verebilirsin; onlar biraz daha uzun yazar.':'';
  $('#l-players').innerHTML=S.players.map(p=>`<li>${av(p.nick)}<span class="nm">${esc(p.nick)}${p.pid===sess.pid?' (sen)':''}</span>${p.host?'<span class="tag">Oda sahibi</span>':''}${p.on?'':'<span class="tag off">bağlantı yok</span>'}${ex[p.pid]&&!h?`<span class="tag ex">+${ex[p.pid]} sn</span>`:''}${h?`<button class="xbtn" data-ex="${esc(p.pid)}">Ek süre: ${ex[p.pid]?'+'+ex[p.pid]+' sn':'yok'}</button>`:''}${h&&p.pid!==sess.pid?`<button class="kick" data-kick="${esc(p.pid)}" aria-label="${esc(p.nick)} adlı oyuncuyu çıkar">×</button>`:''}</li>`).join('');
  const cu=S.settings.custom||[];
  $('#l-cats').innerHTML=ALL.map(c=>`<button type="button" data-c="${c}" class="${S.settings.cats.includes(c)?'on':''}" ${h?'':'disabled'}>${CATS[c]}</button>`).join('')+cu.map(c=>`<button type="button" data-c="${esc(c.id)}" class="cu ${S.settings.cats.includes(c.id)?'on':''}" ${h?'':'disabled'}>${esc(c.name)}${h?` <span data-del="${esc(c.id)}" aria-label="Sil" style="margin-left:4px;opacity:.7">✕</span>`:''}</button>`).join('');
  $('#l-time').value=String(S.settings.time);$('#l-rounds').value=String(S.settings.rounds);$('#l-stop').checked=S.settings.stop;$('#l-easy').checked=!!S.settings.easy;$('#l-surprise').checked=!!S.settings.surprise;
  ['#l-time','#l-rounds','#l-stop','#l-easy','#l-surprise'].forEach(s=>$(s).disabled=!h);
  $('#l-presets').style.display=h?'':'none';$('#l-addcat').style.display=h?'':'none';
  $('#l-hostnote').textContent=h?'· en az 3, en çok 10 kategori':'· oda sahibi belirler';
  $('#b-start').style.display=h?'':'none';
  $('#l-wait').textContent=h&&sess.ws?'Oyun sunucuda çalışır: telefonun kilitlense ya da bir an internetin gitse de oyun kaldığı yerden sürer.':h?'Oyun senin cihazından yönetilir: oyun boyunca bu sayfayı açık tut.':'Oda sahibinin oyunu başlatması bekleniyor…';
}

/* ================= oyun ================= */
let sendT=null,lastSent='',revealed=false;
const now=()=>Date.now()+offset;
const myEnd=()=>S.endsAt+(((S.settings.extra||{})[sess.pid])||0)*1000;
function answers(){const a={};document.querySelectorAll('#p-form input').forEach(i=>a[i.dataset.c]=i.value.trim());return a}
function sendAnswers(force){if(!S||!sess||builtRound!==S.round||!(S.phase==='play'||S.phase==='checking'))return;const a=answers(),j=JSON.stringify(a);if(!force&&j===lastSent)return;lastSent=j;send('ans',{round:S.round,a})}
function buildPlay(){builtRound=S.round;lastSent='';revealed=false;
  $('#p-form').innerHTML=S.settings.cats.map((c,i)=>`<div class="q" data-c="${esc(c)}"><label for="q-${esc(c)}">${esc(catName(c))}</label><input type="search" name="x${Math.random().toString(36).slice(2,7)}" id="q-${esc(c)}" data-c="${esc(c)}" maxlength="40" autocorrect="off" spellcheck="false" data-form-type="other" autocapitalize="words" autocomplete="off" enterkeyhint="${i<S.settings.cats.length-1?'next':'done'}" disabled></div>`).join('');
  const L=$('#p-letter');L.textContent='?';L.className='letter spin';$('#p-wait').style.display='none'}
$('#p-form').addEventListener('input',e=>{const i=e.target;if(!i.dataset.c)return;markQ(i);clearTimeout(sendT);sendT=setTimeout(()=>sendAnswers(false),350);updStop()});
$('#p-form').addEventListener('keydown',e=>{if(e.key==='Enter'){e.preventDefault();const ins=[...document.querySelectorAll('#p-form input')],i=ins.indexOf(e.target);if(i>=0&&i<ins.length-1)ins[i+1].focus();else e.target.blur()}});
function markQ(i){const v=i.value.trim(),q=i.parentElement;if(!v){q.className='q';return}const f=v.charAt(0).toLocaleUpperCase('tr-TR');q.className='q '+((HAT[f]||f)===S.letter?'ok':'bad')}
function updStop(){const a=answers(),full=S.settings.cats.every(c=>a[c]),b=$('#b-stop');b.style.display=S.settings.stop?'':'none';b.disabled=!full||!!S.stopBy;b.textContent=S.stopBy?'Süre azaldı!':full?'Bitti!':'Bitti! (önce hepsini doldur)'}
$('#b-stop').addEventListener('click',()=>{sendAnswers(true);setTimeout(()=>send('stop'),150)});
const SPECIAL={double:'⭐ ÇİFT PUAN TURU! Her cevap iki kat ⭐',fast:'⚡ HIZLI TUR! Sadece 30 saniye ⚡'};
function renderPlay(){
  if(builtRound!==S.round)buildPlay();
  $('#p-round').textContent=`Tur ${S.round} / ${S.settings.rounds}`;$('#p-code').textContent=S.code;
  const sp=$('#p-special');if(S.special){sp.textContent=SPECIAL[S.special];sp.classList.add('on')}else sp.classList.remove('on');
  const sb=$('#p-stop');if(S.stopBy){sb.textContent=`${S.stopBy} "Bitti!" dedi. Son saniyeler!`;sb.classList.add('on')}else sb.classList.remove('on');
  const ex=S.settings.extra||{};
  $('#p-prog').innerHTML=S.players.map(p=>`<span class="${p.filled>=S.settings.cats.length?'full':''}">${esc(p.nick)} ${p.filled||0}/${S.settings.cats.length}${ex[p.pid]?' · +'+ex[p.pid]+'sn':''}</span>`).join('');
  updStop()}
const ALPH='ABCÇDEFGHİKLMNOÖPRSŞTUÜVYZ';
let locked=false;
function tick(){requestAnimationFrame(tick);updConn();
  if(S&&sess&&S.hostPid!==sess.pid&&!sess.ws){const stale=Date.now()-stateAt>45000&&S.phase!=='final';$('#takeover').style.display=stale?'block':'none'}else $('#takeover').style.display='none';
  if(!S||S.phase!=='play'||builtRound!==S.round)return;
  const rt=(S.special==='fast'?Math.min(30,S.settings.time):S.settings.time)*1000,end=myEnd(),startAt=S.endsAt-rt,t=now(),L=$('#p-letter');
  if(t<startAt&&!S.stopBy){L.textContent=ALPH[Math.floor(t/90)%ALPH.length];$('#p-hint').textContent='Harf seçiliyor…';$('#p-time').textContent=Math.max(1,Math.ceil((startAt-t)/1000));$('#p-time').className='time';$('#p-tfill').style.width='100%';return}
  if(!revealed){revealed=true;locked=false;L.textContent=S.letter;L.className='letter pop';$('#p-hint').textContent=`"${S.letter}" ile başlayan cevaplar yaz`;document.querySelectorAll('#p-form input').forEach(i=>i.disabled=false);const f=document.querySelector('#p-form input');if(f)f.focus({preventScroll:true});beep(880,.15)}
  const rem=Math.max(0,end-t),low=rem<10000,tx=$('#p-time');tx.textContent=Math.ceil(rem/1000)+' sn';tx.className='time'+(low&&rem>0?' low':'');
  $('#p-tbar').className='tbar'+(low?' low':'');$('#p-tfill').style.width=Math.min(100,rem/(end-startAt)*100)+'%';
  const sec=Math.ceil(rem/1000);if(low&&sec!==tick.s&&sec>0){tick.s=sec;beep(520,.06)}
  if(rem<=0&&!locked){locked=true;sendAnswers(true);document.querySelectorAll('#p-form input').forEach(i=>i.disabled=true);const w=$('#p-wait');w.style.display='block';w.textContent='Süren doldu! Ek süresi olanlar yazmaya devam ediyor…';$('#b-stop').disabled=true}}
requestAnimationFrame(tick);
function muted(){try{return localStorage.getItem('aos_mute')==='1'}catch(e){return false}}
let AC=null;function beep(f,d,v=.12){if(muted())return;try{AC=AC||new(window.AudioContext||window.webkitAudioContext)();const o=AC.createOscillator(),g=AC.createGain(),t=AC.currentTime;o.frequency.value=f;g.gain.setValueAtTime(v,t);g.gain.exponentialRampToValueAtTime(.001,t+d);o.connect(g);g.connect(AC.destination);o.start(t);o.stop(t+d+.02)}catch(e){}}
document.addEventListener('pointerdown',()=>{try{AC=AC||new(window.AudioContext||window.webkitAudioContext)();AC.resume()}catch(e){}},{once:true});
$('#takeover').addEventListener('click',()=>{if(!S||H)return;H=new Host(S.code,sess.pid,sess.nick,S,NET);H.R.hostPid=sess.pid;sess.host=true;saveSess();hostStart()});

/* ================= cevapları tek tek açma ================= */
let rvDone=LS.get('is2_rv',''),rvTimers=[];
function stopReveal(){rvTimers.forEach(clearTimeout);rvTimers=[];$('#rv').classList.remove('on')}
$('#rv-skip').addEventListener('click',stopReveal);
$('#b-replay').addEventListener('click',()=>{if(S&&S.result)reveal(S.result,true)});
function comment(R,c){const pids=Object.keys(R.rows),val=pids.filter(p=>R.rows[p][c].ok),ans=pids.filter(p=>R.rows[p][c].a);
  if(!ans.length)return'Kimse bir şey yazamadı! 🙈';if(!val.length)return'Geçerli cevap çıkmadı 😅';
  if(val.length===1&&pids.length>1)return`Bir tek ${R.nicks[val[0]]} bildi! 🎯`;
  const g={};for(const p of val){const k=R.rows[p][c].canon;(g[k]=g[k]||[]).push(p)}const big=Object.values(g).sort((a,b)=>b.length-a.length)[0];
  if(big.length===val.length&&val.length>1)return`Herkes aynı şeyi yazmış: ${R.rows[big[0]][c].a}! 🤝`;
  if(big.length>1)return`${big.map(p=>R.nicks[p]).join(' ve ')} aynı cevabı vermiş 👯`;return'Herkes farklı cevap verdi, tam puanlar! 👏'}
function reveal(R,force){if(!R)return;const id=(S.gameId||S.code)+'-'+R.round;if(!force&&rvDone===id)return;rvDone=id;LS.set('is2_rv',id);
  stopReveal();const rm=matchMedia('(prefers-reduced-motion: reduce)').matches,pids=Object.keys(R.rows).sort((a,b)=>String(R.nicks[a]).localeCompare(String(R.nicks[b]),'tr'));
  $('#rv').classList.add('on');let t=0;const stepP=rm?120:520,stepC=rm?400:1500;
  R.cats.forEach((c,ci)=>{rvTimers.push(setTimeout(()=>{
      $('#rv-dots').innerHTML=R.cats.map((_,i)=>`<i class="${i<=ci?'on':''}"></i>`).join('');
      $('#rv-cat').textContent=catName(c);$('#rv-sub').textContent=`"${R.letter}" harfi · ${ci+1}/${R.cats.length}`+(R.special==='double'?' · çift puan':'');$('#rv-list').innerHTML='';$('#rv-com').innerHTML='';beep(440,.08)},t));t+=500;
    pids.forEach(pid=>{rvTimers.push(setTimeout(()=>{const r=R.rows[pid][c],n=R.nicks[pid]||'?',d=document.createElement('div');d.className='rvi';
      d.innerHTML=`${av(n)}<span class="v">${r.a?esc(r.a):'<span class="mut">boş</span>'}<small>${esc(n)}</small></span>${mark(r)}<span class="pts p${r.pts}">${r.pts?'+'+r.pts:'0'}</span>`;$('#rv-list').appendChild(d);
      beep(r.ok?(r.pts>=20?988:660):220,.09)},t));t+=stepP});
    rvTimers.push(setTimeout(()=>{$('#rv-com').innerHTML=`<div class="rvc">${esc(comment(R,c))}</div>`},t));t+=stepC});
  rvTimers.push(setTimeout(stopReveal,t+400))}

/* ================= sonuç ================= */
$('#r-tabs').addEventListener('click',e=>{const b=e.target.closest('button');if(!b)return;tab=b.dataset.c;renderResults()});
$('#r-grid').addEventListener('click',e=>{const v=e.target.closest('[data-v]');if(!v)return;const a=v.closest('[data-p]');if(!a)return;
  if(v.dataset.v==='host'){send('override',{target:a.dataset.p,cat:a.dataset.c});return}
  const cur=+(v.dataset.cur||0),want=+v.dataset.v;send('vote',{target:a.dataset.p,cat:a.dataset.c,v:cur===want?0:want})});
$('#b-next').addEventListener('click',()=>send('next'));
$('#b-endnow').addEventListener('click',()=>send('endnow'));
function mark(r){return!r.a?'<span class="mark e">–</span>':r.ok?'<span class="mark y">✓</span>':r.pending&&!r.forced?'<span class="mark q">?</span>':'<span class="mark n">✗</span>'}
function boardHTML(gain){const R=S.result;return S.players.map((p,i)=>{let g=0;if(gain&&R&&R.rows[p.pid])for(const c of R.cats)g+=R.rows[p.pid][c].pts;return`<li class="${p.pid===sess.pid?'me':''}"><span class="rk">${i+1}</span>${av(p.nick)}<span class="nm">${esc(p.nick)}</span>${gain&&g?`<span class="gain">+${g}</span>`:''}<span class="sc">${p.score}</span></li>`}).join('')}
function voteBar(pid,c,r){if(!r.a||r.letterFail)return'';const vs=r.votes||{};let y=0,n=0;for(const p in vs){if(p===pid)continue;if(vs[p]>0)y++;else if(vs[p]<0)n++}const mine=vs[sess.pid]||0,own=pid===sess.pid;
  return`<div class="votes">${own?`<span class="mut" style="font-weight:800;font-size:13px;align-self:center">${y||n?`👍 ${y} · 👎 ${n}`:''}</span>`:`<button data-v="1" data-cur="${mine}" class="${mine>0?'on':''}">👍 ${y}</button><button data-v="-1" data-cur="${mine}" class="${mine<0?'on':''}">👎 ${n}</button>`}${isHost()?`<button data-v="host" class="hostb">${r.ok?'Reddet':'Kabul et'}</button>`:''}</div>`}
function renderResults(){const R=S.result;if(!R)return;
  $('#r-round').textContent=`Tur ${R.round} / ${S.settings.rounds}`;$('#r-code').textContent=S.code;$('#r-letter').textContent=R.letter;$('#r-dbl').textContent=R.special==='double'?'· ⭐ çift puan':'';
  const mine=R.rows[sess.pid]||{};let tot=0;
  $('#r-minelist').innerHTML=R.cats.map(c=>{const r=mine[c]||{a:'',pts:0};tot+=r.pts||0;return`<div class="ans${r.pending?' pend':''}"><span class="k">${esc(catName(c))}</span>${mark(r)}<span class="v">${r.a?esc(r.a):'<span class="mut">boş</span>'}${r.why?`<small>${esc(r.why)}</small>`:''}</span><span class="pts p${r.pts}">${r.pts?'+'+r.pts:'0'}</span></div>`}).join('');
  $('#r-mine').textContent=tot;$('#r-note').innerHTML=S.note?`<p class="note">${esc(S.note)}</p>`:'';
  if(!tab||!R.cats.includes(tab))tab=R.cats[0];
  $('#r-tabs').innerHTML=R.cats.map(c=>`<button class="${c===tab?'on':''}" data-c="${esc(c)}">${esc(catName(c))}</button>`).join('');
  const h=isHost();$('#r-hosthint').textContent='Bir cevaba itirazın mı var? 👍 / 👎 ile oyla, çoğunluk kazanır.'+(h?' Oda sahibi olarak son kararı da verebilirsin.':'')+' Puan: tek geçerli cevap 20 · farklı 10 · aynı 5';
  const pids=Object.keys(R.rows).sort((a,b)=>(R.rows[b][tab].pts-R.rows[a][tab].pts)||String(R.nicks[a]).localeCompare(String(R.nicks[b]),'tr'));
  $('#r-grid').innerHTML=pids.map(pid=>{const r=R.rows[pid][tab],n=R.nicks[pid]||'?';return`<div class="ans${r.pending?' pend':''}" data-p="${esc(pid)}" data-c="${esc(tab)}" style="margin-bottom:6px">${av(n)}<span class="v">${esc(n)}<small>${r.a?esc(r.a)+(r.why?' · '+esc(r.why):''):'boş bıraktı'}</small></span>${mark(r)}<span class="pts p${r.pts}">${r.pts?'+'+r.pts:'0'}</span>${voteBar(pid,tab,r)}</div>`}).join('');
  $('#r-board').innerHTML=boardHTML(true);$('#r-host').style.display=h?'':'none';
  $('#b-next').textContent=R.round>=S.settings.rounds?'Sonuçları gör':'Sonraki tur';$('#b-endnow').style.display=R.round>=S.settings.rounds?'none':'';
  $('#r-wait').textContent=h?'':'Oda sahibinin sonraki turu başlatması bekleniyor…'}

/* ================= final ================= */
$('#b-again').addEventListener('click',()=>send('lobby'));
function renderFinal(){const P=S.players,top=P.slice(0,3),order=[top[1],top[0],top[2]],Hh=[120,170,90],C=['#d9dde6','#f4c95d','#eab78a'],N=[2,1,3];
  $('#f-pod').innerHTML=order.map((p,i)=>p?`<div><div class="n">${esc(p.nick)}</div><div class="s">${p.score} puan</div><div class="bar" style="height:${Hh[i]}px;background:${C[i]}">${N[i]}</div></div>`:'<div></div>').join('');
  const w=P[0];$('#f-title').textContent=w?`Şampiyon: ${w.nick}!`:'Oyun bitti';
  $('#f-sub').textContent=`${S.round} tur oynandı${S.hist?' · harfler: '+S.hist.map(h=>h.letter).join(', '):''}`;
  $('#f-board').innerHTML=boardHTML(false);
  const f=S.funny||[];$('#f-funnycard').style.display=f.length?'':'none';$('#f-funny').innerHTML=f.map(x=>`<li>"${esc(x.a)}" <span class="mut">· ${esc(x.n)}, ${esc(x.c)} (${esc(x.l)})</span></li>`).join('');
  $('#b-again').style.display=isHost()?'':'none';$('#f-wait').textContent=isHost()?'':'Oda sahibi yeni oyunu başlatabilir.'}
function confetti(){const cv=$('#confetti'),c=cv.getContext('2d');cv.width=innerWidth;cv.height=innerHeight;const ps=Array.from({length:160},()=>({x:Math.random()*cv.width,y:-20-Math.random()*cv.height*.6,vx:(Math.random()-.5)*2,vy:2+Math.random()*3,r:Math.random()*6,s:6+Math.random()*6,c:['#f4c95d','#fffaf2','#3a9f74','#7fb3e0','#ec8a6f'][Math.floor(Math.random()*5)]}));let t=0;(function f(){t++;c.clearRect(0,0,cv.width,cv.height);for(const p of ps){p.x+=p.vx;p.y+=p.vy;p.r+=.1;c.save();c.translate(p.x,p.y);c.rotate(p.r);c.fillStyle=p.c;c.fillRect(-p.s/2,-p.s/4,p.s,p.s/2);c.restore()}if(t<280)requestAnimationFrame(f);else c.clearRect(0,0,cv.width,cv.height)})()}

/* ================= sonuç kartı ================= */
function cardCanvas(){const W=1080,Hh=1350,cv=document.createElement('canvas');cv.width=W;cv.height=Hh;const c=cv.getContext('2d');
  const g=c.createLinearGradient(0,0,W,Hh);g.addColorStop(0,'#21584a');g.addColorStop(1,'#173b33');c.fillStyle=g;c.fillRect(0,0,W,Hh);
  c.fillStyle='rgba(255,255,255,.06)';for(let i=-Hh;i<W;i+=80){c.beginPath();c.moveTo(i,0);c.lineTo(i+40,0);c.lineTo(i+40+Hh,Hh);c.lineTo(i+Hh,Hh);c.fill()}
  const F=(w,s)=>`${w} ${s}px 'Baloo 2', Nunito, sans-serif`;c.textAlign='center';c.fillStyle='#fff';c.font=F(800,92);c.fillText('İsim Şehir',W/2,150);
  c.font=F(700,40);c.globalAlpha=.9;c.fillText(new Date().toLocaleDateString('tr-TR',{day:'numeric',month:'long',year:'numeric'})+' · aile gecesi',W/2,210);c.globalAlpha=1;
  const P=S.players,top=[P[1],P[0],P[2]],hs=[260,360,200],cols=['#d9dde6','#f4c95d','#eab78a'],nums=['2','1','3'];
  top.forEach((p,i)=>{if(!p)return;const x=W/2+(i-1)*290,base=760,h=hs[i];c.fillStyle=cols[i];c.beginPath();c.roundRect?c.roundRect(x-120,base-h,240,h,[28,28,0,0]):c.rect(x-120,base-h,240,h);c.fill();
    c.fillStyle='#26324a';c.font=F(800,90);c.fillText(nums[i],x,base-h+100);c.fillStyle='#fff';c.font=F(800,44);c.fillText(p.nick.slice(0,12),x,base-h-60);c.font=F(700,36);c.fillText(p.score+' puan',x,base-h-16)});
  c.fillStyle='#fff';c.beginPath();c.roundRect?c.roundRect(80,800,W-160,460,36):c.rect(80,800,W-160,460);c.fill();
  c.textAlign='left';P.slice(0,7).forEach((p,i)=>{const y=870+i*58;c.fillStyle='#6b6880';c.font=F(800,38);c.fillText((i+1)+'.',120,y);c.fillStyle='#26324a';c.fillText(p.nick.slice(0,18),180,y);c.textAlign='right';c.fillText(p.score+'',W-120,y);c.textAlign='left'});
  const f=(S.funny||[])[0];c.textAlign='center';c.fillStyle='#fff';c.font=F(700,34);
  c.fillText(f?`Gecenin cevabı: "${f.a}" (${f.n})`.slice(0,58):`${S.round} tur · harfler: ${(S.hist||[]).map(h=>h.letter).join(' ')}`,W/2,1310);return cv}
$('#b-card').addEventListener('click',async()=>{const cv=cardCanvas(),txt=`İsim Şehir şampiyonu: ${S.players[0]?S.players[0].nick:''}! 🏆\n`+S.players.map((p,i)=>`${i+1}. ${p.nick} — ${p.score}`).join('\n');
  try{const blob=await new Promise(r=>cv.toBlob(r,'image/png'));const file=new File([blob],'isim-sehir-sonuc.png',{type:'image/png'});
    if(navigator.canShare&&navigator.canShare({files:[file]})){await navigator.share({files:[file],text:txt});return}
    const a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download='isim-sehir-sonuc.png';document.body.appendChild(a);a.click();a.remove();
    toast('Kart indirildi. WhatsApp’tan paylaşabilirsin.')}catch(e){if(e&&e.name==='AbortError')return;location.href='https://wa.me/?text='+encodeURIComponent(txt)}});

/* ================= şampiyonluk tablosu ================= */
function saveGame(st){if(!st.gameId)return;const games=LS.get('is2_games',[])||[];if(games.some(g=>g.id===st.gameId))return;
  games.unshift({id:st.gameId,date:Date.now(),rounds:st.round,letters:(st.hist||[]).map(h=>h.letter),players:st.players.map(p=>({n:p.nick,s:p.score})),funny:(st.funny||[]).slice(0,3)});LS.set('is2_games',games.slice(0,200))}
let histBack='s-enter';
function showHist(from){histBack=from;renderHist();show('s-hist')}
$('#b-hist1').addEventListener('click',()=>showHist('s-enter'));$('#b-hist2').addEventListener('click',()=>showHist('s-final'));
$('#b-hback').addEventListener('click',()=>show(histBack));
let clr=0;$('#b-hclear').addEventListener('click',e=>{const b=e.currentTarget;if(Date.now()-clr<4000){LS.set('is2_games',[]);renderHist();b.textContent='Silindi';setTimeout(()=>b.textContent='Kayıtları sıfırla',1500);clr=0}else{clr=Date.now();b.textContent='Emin misin? Tekrar dokun';setTimeout(()=>{if(clr)b.textContent='Kayıtları sıfırla'},4000)}});
function renderHist(){const games=LS.get('is2_games',[])||[],agg={};
  for(const g of games){const max=Math.max(...g.players.map(p=>p.s));for(const p of g.players){const k=tr(p.n);const a=agg[k]||(agg[k]={n:p.n,g:0,w:0,t:0,b:0});a.g++;a.t+=p.s;a.b=Math.max(a.b,p.s);if(p.s===max&&max>0)a.w++}}
  const rows=Object.values(agg).sort((a,b)=>b.w-a.w||b.t-a.t);
  $('#h-table').innerHTML=rows.length?`<thead><tr><th>#</th><th>Oyuncu</th><th class="n">🏆</th><th class="n">Oyun</th><th class="n">En iyi</th><th class="n">Toplam</th></tr></thead><tbody>${rows.map((r,i)=>`<tr><td>${i===0?'👑':i+1}</td><td>${esc(r.n)}</td><td class="n">${r.w}</td><td class="n">${r.g}</td><td class="n">${r.b}</td><td class="n">${r.t}</td></tr>`).join('')}</tbody>`:'<tbody><tr><td class="mut">Henüz kayıtlı oyun yok. İlk oyunu bitirince burada görünecek.</td></tr></tbody>';
  $('#h-games').innerHTML=games.slice(0,12).map(g=>{const s=g.players.slice().sort((a,b)=>b.s-a.s);return`<li><b>${esc(s[0]?s[0].n:'?')} kazandı</b> <span class="mut">· ${new Date(g.date).toLocaleDateString('tr-TR',{day:'numeric',month:'short'})} · ${g.rounds} tur</span><br>${s.map(p=>esc(p.n)+' '+p.s).join(' · ')}</li>`}).join('')||'<li class="mut">—</li>';
  const fun=games.flatMap(g=>g.funny||[]).slice(0,15);$('#h-funny').innerHTML=fun.map(x=>`<li>"${esc(x.a)}" <span class="mut">· ${esc(x.n)}, ${esc(x.c)}</span></li>`).join('')||'<li class="mut">Henüz yok.</li>'}

/* ================= tepki ve sohbet ================= */
let lastFx=0,chatLog=[],chatOpen=false;
function fxSend(o){if(!topics||!sess)return;const t=Date.now();if(t-lastFx<700)return;lastFx=t;const m=Object.assign({pid:sess.pid,n:sess.nick},o);pub(topics.fx,m);}
function onFx(m){if(!m||typeof m!=='object')return;const n=clean(m.n,16);if(m.k==='e'){const e=String(m.e||'').slice(0,4);if(!['😂','👏','😱','🔥','🤔','❤️'].includes(e))return;floaty(e,n)}
  else if(m.k==='m'){const t=clean(m.m,80);if(!t)return;chatLog.push({n,t});chatLog=chatLog.slice(-40);renderChat();if(!chatOpen){toast(`<b>${esc(n)}:</b> ${esc(t)}`,true);if(m.pid!==sess?.pid)$('#chatdot').style.display='block'}}}
function floaty(e,n){const d=document.createElement('div');d.className='floaty';d.style.left=(10+Math.random()*70)+'vw';d.innerHTML=`<b>${e}</b><span>${esc(n)}</span>`;document.body.appendChild(d);setTimeout(()=>d.remove(),2700)}
function toast(html,isHtml){const d=document.createElement('div');if(isHtml)d.innerHTML=html;else d.textContent=html;$('#toasts').appendChild(d);setTimeout(()=>d.remove(),3500);while($('#toasts').children.length>3)$('#toasts').firstChild.remove()}
$('#b-emo').addEventListener('click',()=>$('#emo').classList.toggle('on'));
$('#emo').addEventListener('click',e=>{const b=e.target.closest('button');if(!b)return;fxSend({k:'e',e:b.textContent});$('#emo').classList.remove('on')});
$('#b-chat').addEventListener('click',()=>{chatOpen=true;$('#chat').classList.add('on');$('#chatdot').style.display='none';renderChat()});
$('#b-chatx').addEventListener('click',()=>{chatOpen=false;$('#chat').classList.remove('on')});
$('#quick').addEventListener('click',e=>{const b=e.target.closest('button');if(b)fxSend({k:'m',m:b.textContent})});
$('#chatf').addEventListener('submit',e=>{e.preventDefault();const v=clean($('#chatin').value,80);if(!v)return;lastFx=0;fxSend({k:'m',m:v});$('#chatin').value=''});
function renderChat(){const l=$('#chatlog');l.innerHTML=chatLog.map(x=>`<div><b>${esc(x.n)}:</b> ${esc(x.t)}</div>`).join('')||'<div class="mut">Henüz mesaj yok. Selam ver! 👋</div>';l.scrollTop=l.scrollHeight}

/* ================= yönlendirici ================= */
function show(id){document.querySelectorAll('.scr').forEach(s=>s.classList.toggle('on',s.id===id));window.scrollTo({top:0})}
function show2(id){if($('#s-hist').classList.contains('on'))return;if(!$('#'+id).classList.contains('on'))show(id)}
function render(){const bl=document.getElementById("b-leave");if(bl)bl.textContent=isHost()?"Odayı kapat":"Odadan ayrıl";if(!S||!sess)return;const ph=S.phase;$('#hostpin').style.display=H?'flex':'none';
  if(lastPhase==='play'&&ph!=='play')sendAnswers(true);
  if(ph!=='results')stopReveal();
  if(ph==='lobby'){show2('s-lobby');renderLobby()}
  else if(ph==='play'){show2('s-play');renderPlay()}
  else if(ph==='checking'){show2('s-check');sendAnswers(true)}
  else if(ph==='results'){if(lastPhase!=='results')tab=null;show2('s-res');renderResults();if(lastPhase&&lastPhase!=='results')reveal(S.result)}
  else if(ph==='final'){if(lastPhase!=='final')confetti();show2('s-final');renderFinal()}
  $('#fxbar').classList.toggle('on',ph!=='play');if(ph==='play'){$('#emo').classList.remove('on')}
  lastPhase=ph}

/* ================= açılışta oturumu sürdür ================= */
(async()=>{
  if(!sess||!sess.code||(qCode&&qCode!==sess.code))return;
  if(sess.ws){if(!window.Baglan||!Baglan.acik)return;const r=await Baglan.gir({oyun:'isim',code:sess.code,pid:sess.pid,nick:sess.nick,T,israr:true});if(r.client&&sess){client=r.client;attachClient(sess.code)}else if(r.msg){sess=null;saveSess();$('#e-enter').textContent=r.kod==='yok'?'Önceki oda kapanmış. Yeni oda kurabilirsin.':r.msg}return}
  try{await connect([sess.b||0,0,1,2,3].filter((v,i,a)=>a.indexOf(v)===i))}catch(e){$('#e-enter').textContent='Oyun sunucusuna bağlanılamadı. Sayfayı yenileyip tekrar dene.';return}
  if(sess.host){const saved=LS.get('is2_host',null);H=new Host(sess.code,sess.pid,sess.nick,null,NET);
    if(saved&&saved.code===sess.code){H.R=saved;H.R.settings.extra=H.R.settings.extra||{};if(H.R.phase==='checking')setTimeout(()=>H.judge(),2500)}
    attachClient(sess.code);hostStart()}
  else attachClient(sess.code);
})();
}
