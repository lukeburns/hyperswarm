const Swarm = require('.')
const SecretStream = require('@hyperswarm/secret-stream')

start()

async function start() {
  const swarm1 = new Swarm({ seed: Buffer.alloc(32).fill(4) })
  const swarm2 = new Swarm({ seed: Buffer.alloc(32).fill(5) })

  console.log('SWARM 1 KEYPAIR:', swarm1.keyPair)
  console.log('SWARM 2 KEYPAIR:', swarm2.keyPair)

  swarm1.on('connection', function (connection, info) {
    upgradeConnection('swarm 1', connection, info)
  })
  swarm2.on('connection', function (connection, info) {
    const stream = upgradeConnection('swarm 2', connection, info)
    stream.on('connect', function () {
      stream.write(Buffer.from('hello over the bound PQ inner stream'))
    })
  })

  const key = Buffer.alloc(32).fill(7)

  const discovery1 = swarm1.join(key)
  await discovery1.flushed() // Wait for the first lookup/annnounce to complete.

  swarm2.join(key)

  // await swarm2.flush()
  // await discovery.destroy() // Stop lookup up and announcing this topic.
}

function upgradeConnection(name, connection, info) {
  console.log(`${name} outer connection:`, {
    role: info.client ? 'client' : 'server',
    remotePublicKey: connection.remotePublicKey.toString('hex'),
    publicKey: connection.publicKey.toString('hex'),
    outerHandshakeHash: connection.handshakeHash.toString('hex')
  })

  connection.on('error', (err) => console.error(`${name} OUTER ERR:`, err))

  const stream = new SecretStream(info.client, connection, {
    upgrade: 'bound-pq',
    outerHandshakeHash: connection.handshakeHash
  })

  stream.on('connect', function () {
    console.log(`${name} inner bound PQ upgrade complete:`, {
      remotePublicKey: stream.remotePublicKey.toString('hex'),
      publicKey: stream.publicKey.toString('hex'),
      innerHandshakeHash: stream.handshakeHash.toString('hex')
    })
  })

  stream.on('data', function (data) {
    console.log(`${name} received:`, data.toString())
  })

  stream.on('error', (err) => console.error(`${name} INNER ERR:`, err))

  return stream
}
