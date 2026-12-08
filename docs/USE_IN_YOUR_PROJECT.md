# Using NebulaDB in your own project

**In one sentence:** NebulaDB is a database program you run in a terminal, like Redis. Your
project connects to it and saves and loads data. It is not a website. (The Inspector is an
optional web page that *shows* the database working; your project never needs it.)

## Step 1: start it

```sh
go build -o bin/nebuladb ./cmd/nebuladb
bin/nebuladb -dir ./data          # data is saved in ./data; it listens on 127.0.0.1:6380
```

Leave that terminal open. Stop it with Ctrl+C (it shuts down cleanly). If port 6380 is already used
(for example by a real Redis), pick another: `bin/nebuladb -dir ./data -addr 127.0.0.1:6390`.

## Step 2: talk to it

**From the terminal** (needs `redis-cli`, which comes with Redis):

```sh
redis-cli -p 6380 SET user:1 naman
redis-cli -p 6380 GET user:1
```

**From your program:** use any normal Redis library and point it at `127.0.0.1:6380`.

| Language | Library | Example in this repo |
|---|---|---|
| Python | `pip install redis` | [examples/python/app.py](../examples/python/app.py) |
| Node.js | `npm install ioredis` | [examples/node/app.mjs](../examples/node/app.mjs) |
| Go (server) | any Redis client, e.g. `go-redis` | same idea: connect to `127.0.0.1:6380` |
| Go (inside your program, no server) | this repo's `pkg/nebuladb` | [examples/go-embedded/main.go](../examples/go-embedded/main.go), run with `go run ./examples/go-embedded` |

What is checked: the Go embedded example was run and works, and the exact commands the Python and
Node examples send (`SET`, `GET`, `SET ... EX`, `TTL`, `INCR`, `MSET`, `MGET`, scan, `DEL`) were run
against a real NebulaDB with `redis-cli` and gave correct answers. The Python and Node scripts
themselves were **not executed** (the libraries could not be installed in the environment they were
written in), so if one fails, the first suspect is the script, not the database.

## What you can store and do

Text values under text keys: `SET`, `GET`, `DEL`, `EXISTS`, expiring keys (`SET k v EX 60`, `EXPIRE`,
`TTL`), counters (`INCR`, `DECR`, `INCRBY`), several keys at once (`MSET`, `MGET`), and walking keys in
order (`SCAN`). There are no lists, hashes, sets, pub/sub or transactions.

## Is my data safe?

By default every write is on disk before you get `OK` (`-fsync always`), and if the program is killed
or the computer loses power, the data you were told was saved is still there when you start it again.
Faster, less safe modes exist (`-fsync every`, `-fsync never`); see the README table.

## What not to do

* Don't use it where losing or leaking data would be serious. It is a learning and portfolio project,
  not audited, with no password and no encryption. Keep it on `127.0.0.1` (the default) or a private
  network. For real production work, use real Redis.
* Don't expose ports 6380 or 7380 to the internet.

## Optional: the dashboard

```sh
bin/nebuladb -dir ./data -supervise        # -supervise enables the crash button
cd inspector && npm install && npm run dev  # open http://127.0.0.1:5173
```
Or with Docker: `docker compose up --build`, then open http://localhost:8080.
