// Independent expectations for the single-partition v2 drill in benchmark.py.
// This verifies internal consistency, not who produced a recording.
const range = (start, end) => Array.from({ length: end - start + 1 }, (_, i) => i + start)
const ids = range(1, 3000)
const sends = [...range(1, 1501), 1, ...range(1502, 3000), ...range(1, 120).map((i) => 25 * i)]
const milestones = [
  'Start',
  'Warm',
  'Batch committed',
  'Checkpoint',
  'Worker kill',
  'Worker restart',
  'Posting resumed',
  'Backlog clear',
  'Broker offline',
  'Broker restart',
  'Queue drained',
  'Verified',
]
const counts = [0, 1, 1500, 1500, 1501, 1501, null, 2200, 2200, 2200, 3000, 3000]
const amount = (id) => 100 + ((id * 7919) % 49901)
const expected = ids.map((id) => [id, amount(id)])
const array = (v, n) => Array.isArray(v) && v.length === n
const integer = (n) => Number.isSafeInteger(n) && n >= 0
const requireMatch = (ok, message) => {
  if (!ok) throw new Error(message)
}

export const digest = async (data) =>
  Array.from(
    new Uint8Array(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(JSON.stringify(data)))),
    (v) => v.toString(16).padStart(2, '0'),
  ).join('')

export async function verifyDrill(r) {
  requireMatch(r?.version === 2, 'Choose a v2 run/result.json with offsets and receipts.')
  requireMatch(array(r.points, 12), 'Expected all 12 controller milestones.')
  const times = r.points.map((p, i) => {
    const label = milestones[i]
    requireMatch(
      p?.name === label &&
        Number.isFinite(p.t) &&
        p.t >= 0 &&
        p.t <= 86400 &&
        (i === 0 ? p.t <= 0.1 : p.t >= r.points[i - 1].t),
      'Invalid timing at ' + label + '.',
    )
    requireMatch(
      i === 6 ? integer(p.posted) && p.posted > 1501 && p.posted <= 2200 : p.posted === counts[i],
      'Unexpected payment count at ' + label + '.',
    )
    return Math.round(p.t * 1000)
  })
  requireMatch(integer(r.restored) && r.restored > 0, 'Missing restored checkpoint ID.')
  requireMatch(r.conflict_rejected === true, 'Conflicting amount was not rejected.')
  for (const [name, from, to] of [
    ['worker_resume_s', 4, 6],
    ['worker_drain_s', 4, 7],
    ['broker_drain_s', 9, 10],
    ['broker_outage_s', 8, 10],
  ]) {
    requireMatch(
      r[name] === (times[to] - times[from]) / 1000,
      'Recovery time disagrees with ' + milestones[to] + '.',
    )
  }
  requireMatch(array(r.acknowledged, sends.length), 'Expected 3,121 Kafka offsets.')
  requireMatch(array(r.receipts, sends.length + 1), 'Expected 3,122 database receipts.')
  for (const [i, row] of r.acknowledged.entries()) {
    requireMatch(
      array(row, 3) &&
        row[0] === i &&
        row[1] === sends[i] &&
        integer(row[2]) &&
        row[2] >= (i ? r.acknowledged[i - 1][2] : 0),
      'Offset ' + i + ' must carry payment #' + sends[i] + ' in send order.',
    )
  }

  const posted = new Set(),
    ledger = []
  let previous = 0
  for (const [i, row] of r.receipts.entries()) {
    // The uncheckpointed delivery of #1501 reuses Kafka offset 1500.
    const offset = i > 1500 ? i - 1 : i
    const id = sends[offset],
      replay = i === 1501
    const label = 'Receipt ' + (i + 1) + ' · payment #' + id + ' · '
    requireMatch(array(row, 6) && row[0] === i + 1 && row[1] === id, label + 'unexpected sequence or ID.')
    if (row[2] !== amount(id)) {
      const actual = integer(row[2]) ? '$' + (row[2] / 100).toFixed(2) : 'an invalid amount'
      throw Error(label + 'expected $' + (amount(id) / 100).toFixed(2) + ', found ' + actual + '.')
    }
    requireMatch(
      integer(row[3]) && row[3] >= previous && row[3] >= r.acknowledged[offset][2] && row[3] <= times[11] + 2,
      label + 'invalid delivery time.',
    )
    previous = row[3]
    const first = !posted.has(id)
    requireMatch(row[5] === first, label + (first ? 'missing first posting.' : 'duplicate must be blocked.'))
    requireMatch(row[4] === (!first && !replay), label + 'unexpected Flink state after recovery.')
    if (first) {
      posted.add(id)
      ledger.push([id, row[2]])
    }
  }
  requireMatch(
    r.receipts[1500][3] <= times[4] + 2 &&
      r.receipts[1501][3] >= times[5] - 2 &&
      r.receipts[1503][3] <= times[6] + 2,
    'Payment #1501 must span the worker restart.',
  )
  requireMatch(
    r.acknowledged[2201][2] >= times[8] - 2 &&
      r.acknowledged[2201][2] < times[9] &&
      r.receipts[2202][3] >= times[9] - 2 &&
      r.receipts[3001][3] <= times[10] + 2,
    'Payment #2201 must queue during the broker outage and post after restart.',
  )
  const cents = ledger.reduce((sum, row) => sum + row[1], 0)
  const hash = await digest(ledger)
  requireMatch(
    hash === (await digest(expected)) && r.digest === hash,
    'Ledger fingerprint differs from the manifest.',
  )
  for (const [key, value] of Object.entries({
    unique: posted.size,
    sent: sends.length,
    cents,
    deliveries: r.receipts.length,
    suppressed: r.receipts.length - posted.size,
    replays: r.receipts.length - sends.length,
  })) {
    requireMatch(r[key] === value, 'Reported ' + key + ' does not match the raw evidence.')
  }
  return { ledger, expected }
}
