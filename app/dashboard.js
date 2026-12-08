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
 ctx.fillText('5 minutes ago',40,222); ctx.fillText('Now',width-30,222);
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
 try {
  const [data, latency] = await Promise.all([request('/monitor/data?tenant='+encodeURIComponent(byId('filter').value)), request('/metrics/latency')]);
  latest=data;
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
  if(selected) await inspect(selected);
 } catch(error) {byId('connection').textContent='Connection interrupted · retrying';}
}
byId('filter').onchange=refresh;
window.addEventListener('resize',()=>latest&&chart(latest.series));
themeButton.addEventListener('click',()=>latest&&chart(latest.series));
async function poll(){await refresh();setTimeout(poll,2000);}
poll();
