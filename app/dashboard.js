const themeButton = document.getElementById('theme');
function setTheme(theme) {
 document.documentElement.dataset.theme = theme;
 themeButton.textContent = theme === 'dark' ? 'Light mode' : 'Dark mode';
 localStorage.setItem('delivery-theme', theme);
}
setTheme(localStorage.getItem('delivery-theme') || 'dark');
themeButton.onclick = () => setTheme(document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark');

const byId = id => document.getElementById(id);
let latest, selected = '';
let refreshVersion = 0;
async function request(path, options) {
 const response = await fetch(path, options);
 const data = await response.json();
 if (!response.ok) throw new Error(typeof data.detail === 'string' ? data.detail : JSON.stringify(data.detail));
 return data;
}
function cell(row, value) {
 const td = document.createElement('td'); td.textContent = value; row.append(td); return td;
}
function chart(series) {
 const canvas = byId('chart'), ratio = devicePixelRatio || 1;
 const width = canvas.clientWidth, height = 230;
 canvas.width = width * ratio; canvas.height = height * ratio;
 const ctx = canvas.getContext('2d'); ctx.scale(ratio, ratio);
 const css = getComputedStyle(document.documentElement);
 const max = Math.max(1, ...series.flatMap(p => [p.accepted, p.completed]));
 ctx.font = '12px Segoe UI'; ctx.fillStyle = css.getPropertyValue('--muted');
 for (let i = 0; i <= 4; i++) {
  const y = 15 + i * 45;
  ctx.strokeStyle = css.getPropertyValue('--line'); ctx.beginPath(); ctx.moveTo(40,y); ctx.lineTo(width,y); ctx.stroke();
  ctx.fillText(Math.round(max*(1-i/4)),0,y+4);
 }
 for (const [key, color] of [['accepted','--accent'],['completed','--blue']]) {
  ctx.strokeStyle = css.getPropertyValue(color); ctx.lineWidth = 2.5; ctx.beginPath();
  series.forEach((p,i) => {const x=40+i*(width-48)/29, y=195-p[key]/max*180; i ? ctx.lineTo(x,y) : ctx.moveTo(x,y);}); ctx.stroke();
 }
 ctx.fillStyle = css.getPropertyValue('--muted');
 ctx.fillText(new Date(latest.start*1000).toLocaleString([], {month:'short',day:'numeric',hour:'2-digit',minute:'2-digit'}),40,222); ctx.fillText('Now',width-30,222);
 byId('chartSummary').textContent = series.reduce((s,p)=>s+p.accepted,0)+' events accepted · '+series.reduce((s,p)=>s+p.completed,0)+' deliveries acknowledged in this window';
}
function options(select, tenants, all) {
 const old = select.value;
 select.replaceChildren();
 if(all) select.add(new Option('All tenants',''));
 tenants.forEach(t => select.add(new Option(t.id,t.id)));
 if ([...select.options].some(o=>o.value===old)) select.value=old;
}
async function refresh() {
 const version=++refreshVersion;
 try {
  const [data, latency] = await Promise.all([request('/monitor/data?tenant='+encodeURIComponent(byId('filter').value)+'&window='+byId('timeRange').value), request('/metrics/latency')]);
  if(version!==refreshVersion) return;
  latest=data;
  const seconds=data.bucket_seconds;
  const unit=seconds>=86400?'days':seconds>=3600?'hours':seconds>=60?'minutes':'seconds';
  const size=seconds/(seconds>=86400?86400:seconds>=3600?3600:seconds>=60?60:1);
  byId('bucketLabel').textContent='Counts per '+Number(size.toFixed(2))+' '+unit+'.';
  if(byId('filter').options.length===1) {options(byId('filter'),data.tenants,true); options(byId('tenant'),data.tenants,false); if(data.tenants.some(t=>t.id==='demo')) byId('tenant').value='demo';}
  for(const key of ['done','pending','dead']) byId(key).textContent=(data.counts[key]||0).toLocaleString();
  byId('endpointCount').textContent=data.endpoints.length;
  chart(data.series);
  byId('endpoints').replaceChildren(...data.endpoints.map(ep=>{
   const div=document.createElement('div');div.className='endpoint row';
   const name=document.createElement('span');name.textContent=ep.id;
   const status=document.createElement('span');status.className='muted';
   status.textContent=ep.opened>data.observed_at?'Circuit open':ep.pause>data.observed_at?'Paused '+Math.ceil(ep.pause-data.observed_at)+'s':ep.probe?'Probe pending':'Available · '+ep.rate+'/s';
   div.append(name,status);return div;
  }));
  byId('deliveries').replaceChildren(...data.deliveries.map(d=>{
   const row=document.createElement('tr');
   cell(row,d.part);cell(row,d.ep);cell(row,d.seq);
   const badge=document.createElement('span');badge.className='pill '+d.state;badge.textContent=d.state==='done'?'Acknowledged':d.state;
   cell(row,'').append(badge);cell(row,d.attempts);
   const button=document.createElement('button');button.textContent='Inspect';button.onclick=()=>inspect(d.id);
   cell(row,'').append(button);return row;
  }));
  if(!data.deliveries.length) {const row=document.createElement('tr');const td=cell(row,'No events yet. Publish an event to start monitoring.');td.colSpan=6;byId('deliveries').append(row);}
  byId('latency').replaceChildren(...latency.tenants.map(t=>{
   const row=document.createElement('tr');
   [t.tenant,t.samples,t.p50_s===null?'—':t.p50_s.toFixed(3)+' s',t.p95_s===null?'—':t.p95_s.toFixed(3)+' s',t.pending,t.dead].forEach(v=>cell(row,v));return row;
  }));
  byId('author').textContent=data.profile.name;
  byId('email').textContent=data.profile.email;
  byId('email').href='mailto:'+data.profile.email;
  byId('connection').textContent='Live · updated '+new Date(data.observed_at*1000).toLocaleTimeString();
  if(selected && byId("inspection").open) await inspect(selected, false);
 } catch(error) {if(version!==refreshVersion)return;byId('connection').textContent='Connection interrupted · retrying';}
}
byId('filter').onchange=refresh;
byId('timeRange').onchange=refresh;
window.addEventListener('resize',()=>latest&&chart(latest.series));
themeButton.addEventListener('click',()=>latest&&chart(latest.series));
async function poll(){await refresh();setTimeout(poll,2000);}
poll();

async function inspect(id, open = true) {
 selected=id;
 const dialog=byId('inspection');
 if(open) {
  byId('detail').textContent='Loading delivery explanation...';
  byId('replay').hidden=true;
  if(!dialog.open) dialog.showModal();
 }
 try {
  const data=await request('/deliveries/'+encodeURIComponent(id)+'/explain');
  if(selected!==id || !dialog.open) return;
  const lines=['Delivery '+id,'State: '+data.state,'Reason: '+data.reason.replaceAll('_',' ')];
  if(data.head) lines.push('Blocking head: '+data.head.id,'Sequence: '+data.head.sequence,'Head condition: '+data.head.reason.replaceAll('_',' '),'Last HTTP status: '+(data.head.last_status??'No attempt recorded'));
  for(const [key,deadline] of Object.entries(data.controls||{})) lines.push(key.replaceAll('_',' ')+': '+new Date(deadline*1000).toLocaleTimeString());
  if(data.finished) lines.push('Acknowledged: '+new Date(data.finished*1000).toLocaleString());
  byId('detail').textContent=lines.join('\n');
  byId('replay').hidden=data.state!=='dead';
 }catch(error){if(selected===id && dialog.open) byId('detail').textContent=error.message;}
}
async function publish(tenant, part, payload) {
 return request('/events',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({tenant,partition_key:part,event_id:crypto.randomUUID(),payload})});
}
async function action(button, work) {
 button.disabled=true;
 try{await work();await refresh();}catch(error){byId('notice').textContent=error.message;}
 finally{button.disabled=false;}
}
byId('eventForm').onsubmit=event=>{
 event.preventDefault();
 action(event.submitter,async()=>{
  const payload=JSON.parse(byId('payload').value);
  if(!payload||Array.isArray(payload)||typeof payload!=='object')throw new Error('Payload must be a JSON object.');
  const result=await publish(byId('tenant').value,byId('partition').value,payload);
  byId('notice').textContent='Accepted sequence '+result.sequence+' · '+result.deliveries.length+' partner deliveries';
  if(result.deliveries.length)await inspect(result.deliveries[0]);
 });
};
byId('demo').onclick=()=>action(byId('demo'),async()=>{
 const part='demo-'+Date.now();
 byId('partition').value=part;
 const tenant=byId('tenant').value;
 await publish(tenant,part,{status:'paid',event:'paid'});
 const result=await publish(tenant,part,{status:'shipped',event:'shipped'});
 byId('notice').textContent='Published paid and shipped for '+part+'. Inspect the limited partner to see the ordering dependency. Demo tenant includes a 30-second pause.';
 const limited=latest.endpoints.find(e=>e.tenant===tenant&&e.id.endsWith('/limited'));
 const sorted=latest.endpoints.filter(e=>e.tenant===tenant).sort((a,b)=>a.id.localeCompare(b.id));
 const index=limited?sorted.findIndex(e=>e.id===limited.id):0;
 if(result.deliveries[index])await inspect(result.deliveries[index]);
});
byId('replay').onclick=()=>action(byId('replay'),async()=>{
 const result=await request('/deliveries/'+encodeURIComponent(selected)+'/replay',{method:'POST'});
 byId('notice').textContent='Restored '+result.restored+' deliveries in stream order.';
});

byId('closeInspection').onclick=()=>byId('inspection').close();
byId('inspection').addEventListener('close',()=>{selected='';});
byId('inspection').addEventListener('click',event=>{
 if(event.target!==event.currentTarget) return;
 const bounds=event.currentTarget.getBoundingClientRect();
 if(event.clientX<bounds.left || event.clientX>bounds.right || event.clientY<bounds.top || event.clientY>bounds.bottom) event.currentTarget.close();
});
