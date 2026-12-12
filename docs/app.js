import { digest, verifyDrill } from './drill.mjs'
const $ = (id) => document.getElementById(id)
const fmt = (n) => n.toLocaleString('en-US')
const money = (n) => (n / 100).toLocaleString('en-US', { style: 'currency', currency: 'USD' })
const sec = (t) => (t / 1000).toFixed(3) + 's'
const base = 'https://github.com/nithingm/stream-recovery-lab'
const load = async (name) => {
  const res = await fetch(name + '.json')
  if (!res.ok) throw Error(name)
  return res.json()
}
const shapes = {
  producer: 'M4 7h13m-4-4 4 4-4 4M4 12h5m-5 5h16m-4-4 4 4-4 4',
  kafka:
    'M10 9V6m0 9v3m3-8 4-3m-4 7 4 3M6 12a4 4 0 1 0 8 0 4 4 0 1 0-8 0M8 4a2 2 0 1 0 4 0 2 2 0 1 0-4 0M8 20a2 2 0 1 0 4 0 2 2 0 1 0-4 0M17 6a2 2 0 1 0 4 0 2 2 0 1 0-4 0M17 18a2 2 0 1 0 4 0 2 2 0 1 0-4 0',
  flink: 'M3 6h5c4 0 4 12 8 12h5M3 18h5c4 0 4-12 8-12h5m-3-3 3 3-3 3m0 6 3 3-3 3',
  db: 'M4 6a8 3.5 0 1 0 16 0 8 3.5 0 1 0-16 0v12c0 5 16 5 16 0V6M4 12c0 5 16 5 16 0',
}
const icon = (id) =>
  '<svg width="30" height="30" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="' +
  shapes[id] +
  '"/></svg>'
const total = (rows) => rows.reduce((s, row) => s + row[1], 0)
const metric = (name, value, cls = '') =>
  '<div><span>' + name + '</span><strong class="' + cls + '">' + value + '</strong></div>'
const cta = (id, body) => '<button data-id="' + id + '">' + body + '</button>'
async function main() {
  const [reference, first, second] = await Promise.all(['events', 'result', 'repeat'].map(load))
  const baseline = await verifyDrill(reference)
  let cleanup,
    fileUrl,
    request = 0
  async function activate(r, evidence, source) {
    cleanup?.()
    if (fileUrl) URL.revokeObjectURL(fileUrl)
    const local = source === 'Local file'
    const url = new URL(location.href)
    if (source === 'Run 4') url.searchParams.set('recording', '4')
    else url.searchParams.delete('recording')
    history.replaceState(null, '', url)
    fileUrl = local ? URL.createObjectURL(new Blob([JSON.stringify(r)], { type: 'application/json' })) : null
    $('active-run').hidden = r === reference
    $('source').textContent = source + ' · Active in explorer and audit'
    $('run').textContent = local ? 'LOCAL FILE · THIS TAB ONLY' : 'RECORDED DOCKER RUN ↗'
    if (local) $('run').removeAttribute('href')
    else $('run').href = base + '/actions/runs/' + r.run
    for (const link of document.querySelectorAll('.raw')) {
      link.href = fileUrl || (r === reference ? 'events.json' : 'fourth.json')
      if (local) link.download = 'result.json'
      else link.removeAttribute('download')
    }
    $('find').value = ''
    $('filter').value = 'all'
    cleanup = await render(r, evidence, [first, second, reference])
  }
  async function compare(file, altered = false) {
    const token = ++request
    const status = $('feedback')
    $('comparison').hidden = true
    $('activate').onclick = null
    status.hidden = false
    status.className = ''
    status.textContent = 'Checking offsets, receipts and ledger…'
    try {
      if (file && file.size > 2 * 1024 * 1024) throw Error('Choose a JSON file smaller than 2 MB.')
      const data = file ? JSON.parse(await file.text()) : await load('fourth')
      if (altered) data.receipts[1501][2] += 1
      const evidence = await verifyDrill(data)
      if (token !== request) return
      const source = file ? 'Local file' : 'Run 4'
      status.className = 'mint'
      status.textContent =
        source + ' matches the drill · 3,121 offsets · 3,122 receipts · 3,000 payments posted once'
      const delta = (label, key) => {
        const diff = data[key] - reference[key]
        return metric(
          label + ' · vs run 3',
          data[key].toFixed(3) + 's (' + (diff > 0 ? '+' : '') + diff.toFixed(3) + 's)',
        )
      }
      $('delta').innerHTML =
        delta('Worker recovery', 'worker_resume_s') + delta('Broker drain', 'broker_drain_s')
      $('comparison').hidden = false
      $('activate').onclick = async () => {
        location.hash = 'replay'
        await activate(data, evidence, source)
      }
    } catch (error) {
      if (token !== request) return
      status.className = 'gold'
      status.textContent =
        (altered ? 'Added 1¢ to a copy of run 4. Totals unchanged. ' : '') +
        'Cannot replay · ' +
        (error instanceof SyntaxError ? 'Invalid JSON. Open the drill result file.' : error.message)
    }
  }
  $('fourth').onclick = () => compare()
  $('corrupt').onclick = () => compare(null, true)
  $('choose').onclick = () => $('file').click()
  $('file').onchange = (e) => {
    const file = e.target.files[0]
    e.target.value = ''
    if (file) compare(file)
  }
  $('reset-source').onclick = () => {
    ++request
    $('activate').onclick = null
    $('feedback').hidden = $('comparison').hidden = true
    activate(reference, baseline, 'Run 3')
  }
  if (new URL(location.href).searchParams.get('recording') === '4') {
    const fourth = await load('fourth')
    await activate(fourth, await verifyDrill(fourth), 'Run 4')
  } else await activate(reference, baseline, 'Run 3')
}

async function render(r, { ledger: rows, expected }, runs) {
  const names = Object.fromEntries(r.points.map((p) => [p.name, Math.round(p.t * 1000)]))
  const end = names.Verified,
    kill = names['Worker kill'],
    recover = names['Posting resumed'],
    down = names['Broker offline'],
    drained = names['Queue drained']
  const records = expected.map(([id, cents]) => ({ id, cents, sends: [], hits: [] }))
  for (const [offset, id, t] of r.acknowledged) records[id - 1].sends.push({ offset, t })
  for (const [seq, id, cents, t, seen, posted] of r.receipts) {
    if (records[id - 1].cents !== cents) throw Error('Conflicting receipt')
    records[id - 1].hits.push({ seq, t, seen, posted })
  }
  for (const item of records) {
    if (!item.sends.length || item.hits.filter((h) => h.posted).length !== 1) throw Error('Incomplete ledger')
    item.wait = item.hits[0].t - item.sends[0].t
    item.replayed = item.hits.length > item.sends.length
    item.label = item.replayed
      ? 'Crash replay'
      : item.sends.length > 1
        ? 'Repeated ID'
        : item.sends[0].t >= down
          ? 'Broker outage'
          : item.sends[0].t >= kill
            ? 'Worker backlog'
            : 'Normal delivery'
  }
  let item,
    clock = 0,
    playing = false,
    stopAt,
    frame,
    steps = [],
    index = 0,
    simulation = false,
    offset = 0,
    issues = [],
    revision = 0,
    trail = []
  const resumedAt = r.receipts.find((x) => x[3] > kill)[3]
  const posts = r.receipts.filter((x) => x[5]).map((x) => x[3])
  const count = (t) => {
    let lo = 0,
      hi = posts.length
    while (lo < hi) {
      let mid = (lo + hi) >> 1
      if (posts[mid] <= t) lo = mid + 1
      else hi = mid
    }
    return lo
  }
  $('scrub').max = end
  $('pipeline').innerHTML = [
    ['producer', 'Producer'],
    ['kafka', 'Kafka'],
    ['flink', 'Flink'],
    ['db', 'PostgreSQL'],
  ]
    .map(
      ([key, name]) =>
        '<button id="' +
        key +
        '" class="node"><i>' +
        icon(key) +
        '</i><b>' +
        name +
        '</b><small></small></button>',
    )
    .join('')
  $('summary').innerHTML =
    metric('Payments posted', fmt(r.unique) + ' / ' + fmt(r.unique), 'mint') +
    metric('Duplicates blocked', r.suppressed) +
    metric('Worker recovery', r.worker_resume_s.toFixed(2) + ' s') +
    metric('Broker drain', r.broker_drain_s.toFixed(2) + ' s')
  function chart() {
    const x = (t) => 12 + (696 * t) / end,
      y = (n) => 131 - (92 * n) / r.unique
    const xy = posts.map((t, i) => 'H' + x(t).toFixed(2) + 'V' + y(i + 1).toFixed(2)).join('')
    const d = 'M12 131' + xy + 'H708'
    const shade = (a, b, txt) =>
      '<rect x="' +
      x(a) +
      '" y="32" width="' +
      (x(b) - x(a)) +
      '" height="99" fill="#ffae5618"/><text x="' +
      x(a) +
      '" y="21" fill="#ffc378">' +
      txt +
      '</text>'
    $('chart').innerHTML =
      '<defs><linearGradient id="fill" x1="0" x2="0" y1="0" y2="1"><stop stop-color="#5ee3bd" stop-opacity=".33"/><stop offset="100%" stop-color="#5ee3bd" stop-opacity="0"/></linearGradient></defs>' +
      shade(kill, recover, 'Worker') +
      shade(down, drained, 'Broker') +
      '<path d="' +
      d +
      'V131H12Z" fill="url(#fill)"/><path d="' +
      d +
      '" stroke="#5ee3bd" stroke-width="2.4" fill="none"/>' +
      [0, 10, 20, 30, 40]
        .map((t) => '<text x="' + x(t * 1000) + '" y="158" fill="#9daec4">' + t + 's</text>')
        .join('') +
      '<g id="cursor"><path d="M0 30V139" stroke="white" stroke-dasharray="3 3"/><circle id="cursor-dot" r="6" stroke="#132431" stroke-width="2" fill="white"/></g>'
  }
  chart()
  function stop() {
    cancelAnimationFrame(frame)
    playing = false
    $('play').textContent = '▶ Replay payment'
    $('all').textContent = 'Full run'
    $('pipeline').classList.remove('running')
  }
  function draw(t) {
    clock = Math.min(end, Math.max(0, Math.round(t)))
    const n = count(clock)
    $('stamp').textContent = '+' + sec(clock)
    $('posted').textContent = fmt(n) + ' posted'
    $('scrub').value = clock
    $('scrub').setAttribute('aria-valuetext', sec(clock) + ' · ' + n + ' posted')
    $('cursor').setAttribute('transform', 'translate(' + (12 + (696 * clock) / end) + ' 0)')
    $('cursor-dot').setAttribute('cy', 131 - (92 * n) / r.unique)
    const event = steps.findLastIndex((s) => s.t <= clock)
    if (event === index) return
    index = event
    const s = steps[index]
    $('title').textContent = s.title
    $('caption').textContent = s.note
    $('prev').disabled = index === 0
    $('next').disabled = index === steps.length - 1
    for (const b of $('trail').children) b.classList.toggle('selected', +b.dataset.t === s.t)
    const paused = clock >= kill && clock < resumedAt,
      offline = clock >= down && clock < drained
    for (const [k, v] of Object.entries({
      producer: offline ? 'Buffering' : 'Ready',
      kafka: offline ? (clock < names['Broker restart'] ? 'Offline' : 'Draining') : 'Available',
      flink: paused
        ? clock < names['Worker restart']
          ? 'Killed'
          : 'Restoring'
        : clock >= resumedAt
          ? 'CP ' + r.restored
          : 'Running',
      db: 'Durable',
    })) {
      $(k).classList.toggle('error', (k === 'flink' && paused) || (k === 'kafka' && offline))
      $(k).classList.toggle('hot', s.node === k)
      $(k).querySelector('small').textContent = v
    }
  }
  function seek(t) {
    stop()
    index = -1
    draw(t)
  }
  function play(full = false) {
    if (playing) {
      stop()
      return
    }
    const from = full ? 0 : item.sends[0].t
    stopAt = full ? end : item.hits.at(-1).t
    const milestones = full ? [] : trail.map((s) => s.t).filter((t) => t > from)
    playing = true
    $('pipeline').classList.add('running')
    $(full ? 'all' : 'play').textContent = 'Ⅱ Pause'
    let before = performance.now(),
      now = from,
      hold = full ? 0 : before + 1000
    index = -1
    draw(from)
    const tick = (t) => {
      if (t > hold) now += Math.min(100, t - before) * Number($('speed').value)
      before = t
      if (now >= milestones[0]) {
        now = milestones.shift()
        hold = t + 1200
      }
      draw(Math.min(stopAt, now))
      if (now < stopAt) frame = requestAnimationFrame(tick)
      else stop()
    }
    frame = requestAnimationFrame(tick)
  }
  function diff() {
    const extra = item.cents * (item.hits.length - 1)
    $('diff').innerHTML =
      '<span>' +
      (simulation ? 'Without deduplication · hypothetical' : 'Actual ledger effect') +
      '</span><strong class="' +
      (simulation && extra ? 'gold' : 'mint') +
      '">' +
      money(item.cents + (simulation ? extra : 0)) +
      '</strong>'
    $('simulate').setAttribute('aria-pressed', simulation)
    $('simulate').textContent = simulation ? 'Restore recorded result' : 'Disable deduplication'
  }
  function inspect(id, update = true) {
    stop()
    item = records[id - 1] || records[1500]
    index = -1
    simulation = false
    $('payment').value = item.id
    $('number').textContent = 'PAYMENT #' + item.id
    $('amount').textContent = money(item.cents)
    $('result').textContent =
      item.hits.length + ' ' + (item.hits.length === 1 ? 'delivery' : 'deliveries') + ' · 1 posted'
    $('headline').textContent = item.replayed
      ? 'One payment. Two deliveries.'
      : item.sends.length > 1
        ? 'Two messages. One posting.'
        : item.label === 'Broker outage'
          ? 'Where did the payment wait?'
          : item.label === 'Worker backlog'
            ? 'What happens to the backlog?'
            : 'Follow a payment.'
    for (const b of document.querySelectorAll('.presets [data-id]'))
      b.setAttribute('aria-pressed', Number(b.dataset.id) === item.id)
    steps = r.points.map((p) => ({
      t: names[p.name],
      title: p.name,
      node: 'flink',
      note: fmt(p.posted) + ' unique payments recorded at this milestone.',
    }))
    const explain = {
      Start: ['producer', 'Recording started', 'The dedicated Kafka topic and ledger are empty.'],
      Checkpoint: [
        'flink',
        'State saved',
        'Flink captured source offsets and keyed amounts before the crash.',
      ],
      'Worker kill': ['flink', 'Worker killed', 'Payment #1501 committed before the next checkpoint.'],
      'Worker restart': [
        'flink',
        'Restoring the worker',
        'Flink restores its earlier offsets. The committed payment is read again.',
      ],
      'Posting resumed': [
        'flink',
        'Worker recovered',
        'Checkpoint ' + r.restored + ' restored. New payments are posting again.',
      ],
      'Broker offline': ['kafka', 'Broker stopped', 'The producer buffers 800 payments in memory.'],
      'Broker restart': ['kafka', 'Broker restarting', 'The producer reconnects and drains its queue.'],
      'Queue drained': ['db', 'Queue drained', 'All 3,000 IDs posted. The controller now resends 120 IDs.'],
      Verified: ['db', 'Ledger verified', 'Every ID and amount matched the payment manifest.'],
    }
    for (const s of steps) if (explain[s.title]) [s.node, s.title, s.note] = explain[s.title]
    trail = []
    for (const m of item.sends)
      trail.push({
        t: m.t,
        title: 'Enqueued',
        node: 'producer',
        note: 'Kafka offset ' + m.offset + ' · partition 0',
        hint: 'Enqueued for Kafka',
      })
    for (const h of item.hits)
      trail.push({
        t: h.t,
        node: 'db',
        title: h.posted ? 'Payment posted' : h.seen ? 'Repeat ID blocked' : 'Replay blocked',
        note: h.posted
          ? 'Applied ' + money(item.cents) + ' once.'
          : h.seen
            ? 'Flink recognized the ID. PostgreSQL kept the balance unchanged.'
            : 'Flink had no saved state for #' + item.id + '. PostgreSQL found the committed ID.',
        hint: 'Receipt ' + h.seq + ' · ' + (h.seen ? 'State hit' : 'State miss'),
      })
    if (item.replayed)
      trail.push({ ...steps.find((s) => s.t === kill), hint: 'After commit, before checkpoint' })
    if (item.sends[0].t >= down)
      trail.push({
        ...steps.find((s) => s.t === names['Broker restart']),
        hint: 'Producer held the payment',
      })
    trail.sort((a, b) => a.t - b.t)
    steps.push(...trail.filter((s) => !steps.includes(s)))
    steps = steps
      .filter((s) => !trail.some((e) => e.t === s.t) || trail.includes(s))
      .sort((a, b) => a.t - b.t)
    $('trail').innerHTML = trail
      .map(
        (s) =>
          '<button data-t="' +
          s.t +
          '"><span><b>' +
          s.title +
          '</b><small>' +
          (s.node === 'producer' ? s.note : s.hint) +
          '</small></span><time>' +
          sec(s.t) +
          '</time></button>',
      )
      .join('')
    diff()
    draw(item.hits.at(-1).t)
    if (update) {
      const url = new URL(location.href)
      url.searchParams.set('payment', item.id)
      url.searchParams.delete('stage')
      history.replaceState(null, '', url)
    }
  }
  $('play').onclick = () => play()
  $('pipeline').onclick = (e) => {
    const node = e.target.closest('.node')
    if (!node) return
    const info = {
      producer: [
        'Producer · #' + item.id,
        item.sends.length +
          ' enqueue event' +
          (item.sends.length > 1 ? 's' : '') +
          ' · first enqueue to ledger receipt ' +
          sec(item.wait),
      ],
      kafka: [
        'Kafka · partition 0',
        'Acknowledged offsets: ' +
          item.sends.map((m) => m.offset).join(', ') +
          (item.replayed ? ' · One source message was replayed.' : ''),
      ],
      flink: [
        'Flink · keyed state',
        item.hits
          .map((h) => 'Receipt ' + h.seq + ' · ' + (h.seen ? 'ID recognized' : 'ID unseen'))
          .join(' / '),
      ],
      db: [
        'PostgreSQL · primary key',
        item.hits.length + ' delivery attempts · 1 insert · ' + money(item.cents) + ' posted',
      ],
    }
    seek(node.id === 'producer' || node.id === 'kafka' ? item.sends[0].t : item.hits.at(-1).t)
    document.querySelectorAll('.node').forEach((n) => n.classList.toggle('hot', n === node))
    ;[$('title').textContent, $('caption').textContent] = info[node.id]
  }
  $('all').onclick = () => play(true)
  $('next').onclick = () => seek(steps[Math.min(index + 1, steps.length - 1)].t)
  $('prev').onclick = () => seek(steps[Math.max(steps.findLastIndex((s) => s.t <= clock) - 1, 0)].t)
  $('scrub').oninput = (e) => seek(+e.target.value)
  $('simulate').onclick = () => {
    simulation = !simulation
    diff()
  }
  $('trail').onclick = (e) => {
    const b = e.target.closest('button')
    if (b) seek(+b.dataset.t)
  }
  $('lookup').onsubmit = (e) => {
    e.preventDefault()
    inspect(+$('payment').value)
  }
  function list() {
    const filter = $('filter').value
    const found = records.filter(
      (i) =>
        String(i.id).includes($('find').value.trim()) &&
        { all: true, replay: i.replayed, repeat: i.sends.length > 1, late: i.wait > 5000 }[filter],
    )
    $('list').innerHTML =
      found
        .slice(offset, offset + 10)
        .map((i) =>
          cta(i.id, '<b>#' + i.id + '</b><span>' + money(i.cents) + '</span><small>' + i.label + '</small>'),
        )
        .join('') || 'No matches'
    $('page').textContent = found.length
      ? offset + 1 + '–' + Math.min(found.length, offset + 10) + ' of ' + fmt(found.length)
      : '0 payments'
    $('back').disabled = offset === 0
    $('more').disabled = offset + 10 >= found.length
  }
  $('browse').onclick = () => {
    offset = 0
    list()
    $('picker').showModal()
  }
  $('close').onclick = () => $('picker').close()
  $('find').oninput = $('filter').onchange = () => {
    offset = 0
    list()
  }
  $('back').onclick = () => {
    offset = Math.max(0, offset - 10)
    list()
  }
  $('more').onclick = () => {
    offset += 10
    list()
  }
  const selectPayment = (e) => {
    const b = e.target.closest('[data-id]')
    if (!b) return
    $('picker').close()
    inspect(+b.dataset.id)
    if (location.hash !== '#replay') location.hash = 'replay'
  }
  document.addEventListener('click', selectPayment)
  async function audit(mode) {
    const token = ++revision
    const data = structuredClone(rows)
    if (mode === 'swap') [data[1500][1], data[1501][1]] = [data[1501][1], data[1500][1]]
    if (mode === 'missing') data.splice(1500, 1)
    if (mode === 'duplicate') data.push(data[1500])
    if (mode === 'unguarded') data.splice(0, data.length, ...r.receipts.map((x) => [x[1], x[2]]))
    const hash = await digest(data)
    if (token !== revision) return
    const byId = new Map()
    for (const [id, cents] of data) byId.set(id, (byId.get(id) || 0) + cents)
    issues = expected
      .map(([id, cents]) => ({ id, expected_cents: cents, actual_cents: byId.get(id) || 0 }))
      .filter((d) => d.expected_cents !== d.actual_cents)
    for (const b of $('mutations').children) b.setAttribute('aria-pressed', b.dataset.change === mode)
    const check = (name, pass) => metric(name, pass ? 'Pass' : 'Fail', pass ? 'mint' : 'gold')
    $('checks').innerHTML =
      check('Count & unique IDs', data.length === r.unique && byId.size === r.unique) +
      check('Total in cents', total(data) === r.cents) +
      check('SHA-256 fingerprint', hash === r.digest) +
      metric('Balance difference', money(total(data) - r.cents))
    $('verdict').textContent =
      mode === 'swap'
        ? 'Total unchanged. Two payments are wrong.'
        : issues.length
          ? issues.length + ' affected IDs'
          : 'All 3,000 payments match.'
    $('mismatches').innerHTML = issues
      .map((d) =>
        cta(
          d.id,
          '<b>#' +
            d.id +
            '</b><span>Expected ' +
            money(d.expected_cents) +
            '</span><span>Test ' +
            money(d.actual_cents) +
            '</span><span>Inspect ↗</span>',
        ),
      )
      .join('')
  }
  $('mutations').onclick = (e) => {
    if (e.target.dataset.change) audit(e.target.dataset.change)
  }
  $('download').onclick = () => {
    const a = document.createElement('a')
    a.download = 'differences.json'
    a.href = URL.createObjectURL(new Blob([JSON.stringify(issues, null, 2)], { type: 'application/json' }))
    a.click()
    setTimeout(() => URL.revokeObjectURL(a.href), 5000)
  }
  for (const x of runs) if (x.digest !== r.digest) throw Error('Run digest mismatch')
  $('runs').innerHTML =
    '<div><b>Measurement</b>' +
    runs
      .map((s, i) => '<a href="' + base + '/actions/runs/' + s.run + '">Run ' + (i + 1) + ' ↗</a>')
      .join('') +
    '</div>' +
    [
      ['Posted IDs', 'unique', ''],
      ['Blocked duplicates', 'suppressed', ''],
      ['Steady rate', 'steady_rate', '/s'],
      ['Worker recovery', 'worker_resume_s', 's'],
      ['Broker drain', 'broker_drain_s', 's'],
      ['Steady p95', 'steady_p95_ms', 'ms'],
      ['Full p95', 'overall_p95_ms', 'ms'],
      ['Prometheus count', 'prometheus_payments', ''],
      ['Grafana panels', 'grafana_panels', ''],
    ]
      .map(
        ([name, key, unit]) =>
          '<div><b>' +
          name +
          '</b>' +
          runs.map((s) => '<span>' + fmt(s[key]) + unit + '</span>').join('') +
          '</div>',
      )
      .join('') +
    '<div><b>Evidence</b>' +
    ['result', 'repeat', 'events'].map((s) => '<a href="' + s + '.json">JSON ↗</a>').join('') +
    '</div>'
  function page() {
    stop()
    const id = ['#verify', '#method'].includes(location.hash) ? location.hash.slice(1) : 'replay'
    for (const el of document.querySelectorAll('section')) el.hidden = el.id !== id
    for (const a of document.querySelectorAll('nav a')) a.classList.toggle('active', a.hash === '#' + id)
    window.scrollTo(0, 0)
  }
  const params = new URLSearchParams(location.search)
  inspect(Number(params.get('payment')) || (params.get('stage') === 'broker' ? 2201 : 1501), false)
  await audit('clean')
  $('state').hidden = true
  window.onhashchange = page
  if (params.has('run') && !location.hash) location.hash = 'method'
  page()
  return () => {
    stop()
    revision++
    document.removeEventListener('click', selectPayment)
    window.onhashchange = null
  }
}
main().catch((e) => {
  $('state').textContent = 'Unable to verify the recording. ' + e.message
  console.error(e)
})
