const test = require('brittle')
const crypto = require('hypercore-crypto')
const createTestnet = require('hyperdht/testnet')
const { timeout } = require('./helpers')

const Hyperswarm = require('..')

const NUM_SWARMS = 4
const NUM_TOPICS = 4
const NUM_FORCE_DISCONNECTS = 12

const STARTUP_MESH_MAX_MS = 60_000
const CHAOS_RESOLVE_MS = 1000 * 45
const POST_CHAOS_MESH_MAX_MS = 120_000
const CHAOS_DURATION = 1000 * 8

const BACKOFFS = [
  100,
  1000,
  CHAOS_DURATION,
  10_000
]

test('chaos - recovers after random disconnections (takes ~60s)', async (t) => {
  t.timeout(400_000)

  const { bootstrap } = await createTestnet(4, t.teardown)

  const swarms = []
  const connections = []
  const peersBySwarm = new Map()

  for (let i = 0; i < NUM_SWARMS; i++) {
    const swarm = new Hyperswarm({
      bootstrap,
      backoffs: BACKOFFS,
      jitter: 0,
      maxParallel: 8
    })
    swarms.push(swarm)
    peersBySwarm.set(swarm, new Set())
    swarm.on('connection', (conn) => {
      connections.push(conn)

      conn.on('error', noop)
      conn.on('close', () => {
        clearInterval(timer)
        const idx = connections.indexOf(conn)
        if (idx === -1) return
        connections.splice(idx, 1)
      })

      const timer = setInterval(() => {
        conn.write(Buffer.alloc(10))
      }, 100)
      conn.write(Buffer.alloc(10))
    })
  }

  for (let t = 0; t < NUM_TOPICS; t++) {
    const tbuf = crypto.randomBytes(32)
    for (const swarm of swarms) {
      const peers = peersBySwarm.get(swarm)
      for (const s of swarms) {
        if (swarm === s) continue
        peers.add(toHexKey(s.keyPair.publicKey))
      }
      await swarm.join(tbuf).flushed()
    }
  }

  for (const s of swarms) await s.flush()
  await waitForFullMesh(peersBySwarm, STARTUP_MESH_MAX_MS, 'startup')

  for (const [swarm, expectedPeers] of peersBySwarm) {
    t.alike(
      swarm.connections.size,
      expectedPeers.size,
      'swarm has the correct number of connections after startup'
    )
    const missingKeys = []
    for (const conn of swarm.connections) {
      const key = toHexKey(conn.remotePublicKey)
      if (!expectedPeers.has(key)) missingKeys.push(key)
    }
    t.alike(missingKeys.length, 0, 'swarm is not missing any expected peers after startup')
  }

  for (let i = 0; i < NUM_FORCE_DISCONNECTS; i++) {
    const when = Math.floor(Math.random() * CHAOS_DURATION)
    setTimeout(() => {
      if (!connections.length) return
      const idx = Math.floor(Math.random() * connections.length)
      connections[idx].destroy()
    }, when)
  }

  await timeout(CHAOS_RESOLVE_MS)
  await waitForFullMesh(peersBySwarm, POST_CHAOS_MESH_MAX_MS, 'after chaos')

  for (const [swarm, expectedPeers] of peersBySwarm) {
    t.alike(
      swarm.connections.size,
      expectedPeers.size,
      'swarm has the correct number of connections'
    )
    const missingKeys = []
    for (const conn of swarm.connections) {
      const key = toHexKey(conn.remotePublicKey)
      if (!expectedPeers.has(key)) missingKeys.push(key)
    }
    t.alike(missingKeys.length, 0, 'swarm is not missing any expected peers')
  }

  for (const swarm of swarms) await swarm.destroy()
})

function toHexKey (k) {
  return Buffer.from(k).toString('hex')
}

async function waitForFullMesh (peersBySwarm, maxMs, label) {
  const t0 = Date.now()
  while (Date.now() - t0 < maxMs) {
    if (isMeshSatisfied(peersBySwarm)) return
    await timeout(400)
  }
  const report = []
  for (const [swarm, expected] of peersBySwarm) {
    report.push(`got ${swarm.connections.size} want ${expected.size}`)
  }
  throw new Error('wait for full mesh (' + label + ') after ' + maxMs + 'ms: ' + report.join('; '))
}

function isMeshSatisfied (peersBySwarm) {
  for (const [swarm, expectedPeers] of peersBySwarm) {
    if (swarm.connections.size !== expectedPeers.size) return false
    for (const conn of swarm.connections) {
      if (!expectedPeers.has(toHexKey(conn.remotePublicKey))) return false
    }
  }
  return true
}

function noop () {}
