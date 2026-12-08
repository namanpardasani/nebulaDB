// Using NebulaDB from Node.js with the normal `ioredis` library.
//
//   cd examples/node && npm install
//   bin/nebuladb -dir ./data              # in another terminal
//   node app.mjs                          # NEBULA_ADDR=host:port to use another address
import Redis from 'ioredis'

const [host, port] = (process.env.NEBULA_ADDR ?? '127.0.0.1:6380').split(':')
const db = new Redis({ host, port: Number(port), lazyConnect: true })
await db.connect()

console.log('ping:', await db.ping())

await db.set('user:1', 'naman')
console.log('user:1 ->', await db.get('user:1'))

await db.set('session:abc', 'logged-in', 'EX', 5) // expires in 5 s
console.log('session ttl:', await db.ttl('session:abc'), 'seconds')

for (let i = 0; i < 3; i++) await db.incr('page:views')
console.log('page views:', await db.get('page:views'))

await db.mset('a', '1', 'b', '2', 'c', '3')
console.log('mget:', await db.mget('a', 'b', 'c'))

await db.del('user:1')
console.log('user:1 after delete ->', await db.get('user:1'))

db.disconnect()
