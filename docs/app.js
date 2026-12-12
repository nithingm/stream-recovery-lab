const $ = id => document.getElementById(id)
const fmt = n => n.toLocaleString('en-US')
const base = 'https://github.com/nithingm/stream-recovery-lab'
const digest = async rows => {
  const bytes = new TextEncoder().encode(JSON.stringify(rows))
  const hash = await crypto.subtle.digest('SHA-256',bytes)
  return Array.from(new Uint8Array(hash), b => b.toString(16).padStart(2,'0')).join('')
}

async function main(){
  const second=new URLSearchParams(location.search).get('run')==='2'
  $('data').href=second?'repeat.json':'result.json'
  const response=await fetch($('data').href)
  if(!response.ok)throw Error('Run artifact unavailable')
  const r=await response.json()
  const points=r.points
  const ix=name=>points.findIndex(p=>p.name===name)
  const last=points.length-1
  let step=ix('Worker kill'),timer=null
  const stories={
    'Start':'The producer opens an idempotent Kafka connection. PostgreSQL starts with an empty ledger.',
    'Warm':'One payment warms the pipeline. The next 1,499 payments measure steady posting throughput.',
    'Batch committed':'The first 1,500 payments are visible in the ledger. We wait for completed checkpoints before creating the failure.',
    'Checkpoint':'Flink snapshots the Kafka offset and keyed payment state. This is the recovery point for the worker.',
    'Worker kill':'Payment 1,501 committed. We paused the sink before the next checkpoint, then killed the Flink worker. That payment will arrive again.',
    'Worker restart':'The producer queued new work and a copy of payment 1. Flink restores its source offsets and keyed state from a completed checkpoint.',
    'Posting resumed':'PostgreSQL rejected the replay of payment 1,501. Flink also recognized payment 1 from before the crash.',
    'Backlog clear':'The ledger caught up to 2,200 payments. The controller waits for fresh checkpoints before stopping Kafka.',
    'Broker offline':'Kafka stopped. The producer queued the last 800 payments in memory while the ledger stayed at 2,200.',
    'Broker restart':'The broker starts on its existing disk. The producer reconnects and flushes the queued messages.',
    'Queue drained':'All unique payments reached PostgreSQL. The controller sends 120 more repeat IDs to exercise deduplication.',
    'Verified':'The audit checked every ID and amount against the producer manifest, then verified the running total, Prometheus count and Grafana dashboard.'
  }
  $('run').href=base+'/actions/runs/'+r.run
  $('run').textContent+=(second?' 2':' 1')+' ↗'
  if(second){$('alternate').textContent='View run 1 ↗';$('alternate').href='?run=1'}
  $('source').href=base+'/tree/'+r.commit
  const metric=(name,value,note)=>'<div class="stat"><span>'+name+'</span><strong>'+value+'</strong><small>'+note+'</small></div>'
  $('stats').innerHTML=metric('Payments reconciled',fmt(r.unique)+' / '+fmt(r.unique),'IDs and amounts matched')+
    metric('Duplicates blocked',fmt(r.suppressed),fmt(r.replays)+' replayed after rollback')+
    metric('Worker recovery',r.worker_resume_s.toFixed(2)+' s','First observed new post')+
    metric('Steady throughput',fmt(r.steady_rate)+'/s','Payments per second')
  $('broker').textContent='The producer buffered 800 payments during a single-broker outage. From restart request to a fully drained queue took '+r.broker_drain_s.toFixed(2)+' seconds.'
  $('worker').textContent='Flink restored checkpoint '+r.restored+'. A deliberately repeated pre-crash ID hit the restored state. The worker cleared its backlog in '+r.worker_drain_s.toFixed(2)+' seconds from the kill request.'
  $('database').textContent=fmt(r.deliveries)+' deliveries led to '+fmt(r.unique)+' ledger rows. A unique ID and a single atomic transaction protected the running total of '+fmt(r.cents)+' cents.'
  $('latency').textContent='P95 time from enqueue to ledger insertion was '+fmt(r.steady_p95_ms)+' ms in the steady batch and '+fmt(r.overall_p95_ms)+' ms across the full run, including outages.'
  $('scrub').max=last
  const targets={worker:ix('Worker kill'),broker:ix('Broker offline'),final:last}
  function draw(){
    const compact=innerWidth<650
    const x0=compact?47:55,y0=37,end=compact?383:728,bottom=compact?212:246
    $('chart').setAttribute('viewBox',compact?'0 0 400 250':'0 0 750 290')
    const x=t=>x0+t/points[last].t*(end-x0)
    const y=n=>bottom-n/r.unique*(bottom-y0)
    const xy=p=>x(p.t)+','+y(p.posted)
    const line=ps=>'M'+ps.map(xy).join(' L')
    const label=(u,v,s,anchor='middle',cls='')=>'<text x="'+u+'" y="'+v+'" text-anchor="'+anchor+'" class="'+cls+'">'+s+'</text>'
    const point=points[step]
    let svg='<defs><linearGradient id="area" x1="0" x2="0" y1="0" y2="1"><stop stop-color="#63edc6" stop-opacity=".19"/><stop offset="100%" stop-color="#63edc6" stop-opacity=".01"/></linearGradient></defs>'
    for(let n=0;n<=r.unique;n+=1000){
      svg+='<path d="M'+x0+' '+y(n)+'H'+end+'" stroke="#2b394b" stroke-dasharray="4 4"/>'+label(x0-10,y(n)+5,fmt(n),'end')
    }
    const tick=Math.max(5,Math.ceil(points[last].t/30)*5)
    for(let t=0;t<=points[last].t;t+=tick)svg+=label(x(t),bottom+28,t+'s')
    for(const [i,j,text] of [[targets.worker,ix('Posting resumed'),compact?'Worker':'Worker down'],[targets.broker,ix('Queue drained'),compact?'Broker':'Kafka outage']]){
      const left=x(points[i].t),right=x(points[j].t)
      svg+='<rect x="'+left+'" y="'+y0+'" width="'+(right-left)+'" height="'+(bottom-y0)+'" fill="#ffc171" opacity=".085"/>'+
        '<path d="M'+left+' '+y0+'V'+bottom+'" stroke="#ffc171" stroke-dasharray="4 5"/>'+label(Math.min(655,left+4),20,text,left>585?'middle':'start','flag')
    }
    svg+='<path d="'+line(points)+'L'+end+' '+bottom+'H'+x0+'Z" fill="url(#area)"/>'+
      '<path d="'+line(points)+'" stroke="#637788" stroke-width="3" fill="none"/>'+
      '<path d="'+line(points.slice(0,step+1))+'" stroke="#63edc6" stroke-width="3.5" fill="none"/>'
    points.forEach((p,i)=>{
      const color=i===step?'#fff':i<step?'#63edc6':'#a4b3c4'
      svg+='<circle cx="'+x(p.t)+'" cy="'+y(p.posted)+'" r="'+(i===step?7:4)+'" stroke="#101d29" stroke-width="2" fill="'+color+'"/>'
    })
    svg+='<circle cx="'+x(point.t)+'" cy="'+y(point.posted)+'" r="12" fill="none" stroke="#63edc6" stroke-width="2"/>'
    $('chart').innerHTML=svg
    $('counter').textContent='STEP '+String(step+1).padStart(2,'0')+' / '+points.length
    $('stamp').textContent='+'+point.t.toFixed(2)+'s'
    $('stage').textContent=point.name==='Worker kill'?'Worker killed':point.name
    $('explanation').textContent=stories[point.name]
    $('progress').textContent=fmt(point.posted)+' of '+fmt(r.unique)+' posted'
    $('bar').style.width=100*point.posted/r.unique+'%'
    $('scrub').value=step
    $('scrub').setAttribute('aria-valuetext',point.name+' at '+point.t+' seconds')
    $('prev').disabled=step===0
    $('next').disabled=step===last
    for(const b of document.querySelectorAll('[data-target]'))b.setAttribute('aria-pressed',step===targets[b.dataset.target])
  }
  function pause(){
    clearInterval(timer);timer=null
    $('play').textContent='▶ Play recovery'
    $('toggle').textContent='▶'; $('toggle').setAttribute('aria-label','Play timeline')
  }
  function move(i){
    pause();step=Math.min(last,Math.max(0,i));draw()
  }
  $('play').onclick=$('toggle').onclick=e=>{
    if(timer){pause();return}
    if(e.currentTarget.id==='play'||step===last)step=0
    draw()
    $('play').textContent='Ⅱ Pause'
    $('toggle').textContent='Ⅱ'; $('toggle').setAttribute('aria-label','Pause timeline')
    $('replay').scrollIntoView({block:'nearest'})
    timer=setInterval(()=>{step++;draw();if(step===last)pause()},2400)
  }
  $('scrub').oninput=e=>move(+e.target.value)
  $('prev').onclick=()=>move(step-1)
  $('next').onclick=()=>move(step+1)
  for(const b of document.querySelectorAll('[data-target]'))b.onclick=()=>move(targets[b.dataset.target])
  const rows=Array.from({length:r.unique},(_,k)=>[k+1,100+((k+1)*7919)%49901])
  if(await digest(rows)!==r.digest)throw Error('Ledger fingerprint differs from the producer manifest')
  async function audit(){
    const mode=$('tamper').value
    const data=structuredClone(rows)
    if(mode==='missing')data.splice(9,1)
    if(mode==='duplicate')data.push(data[0])
    if(mode==='swap')[data[10][1],data[11][1]]=[data[11][1],data[10][1]]
    const hash=await digest(data)
    if($('tamper').value!==mode)return
    const check=(label,ok)=>'<div class="check"><span>'+label+'</span><b class="'+(ok?'ok':'bad')+'">'+(ok?'Pass':'Fail')+'</b></div>'
    $('checks').innerHTML=check('Row count and unique IDs',data.length===r.unique&&new Set(data.map(x=>x[0])).size===r.unique)+
      check('Total amount in cents',data.reduce((s,x)=>s+x[1],0)===r.cents)+check('SHA-256 of ordered IDs and amounts',hash===r.digest)
    $('verdict').textContent=mode==='swap'?'The total still matches. The fingerprint caught both wrong amounts.':
      hash===r.digest?'The expected manifest matches the recorded database fingerprint.':'The altered manifest failed verification.'
  }
  $('tamper').onchange=audit
  const startAt=new URLSearchParams(location.search).get('stage')
  if(Object.hasOwn(targets,startAt))step=targets[startAt]
  await audit();draw()
  window.addEventListener('resize',draw)
  $('state').hidden=true;$('content').hidden=false;$('play').disabled=false
  if(['#verify','#replay','#method'].includes(location.hash))$(location.hash.slice(1)).scrollIntoView()
}
main().catch(error=>{$('state').textContent='Unable to verify this run. '+error.message;console.error(error)})
