# NebulaDB v0.1.0

A crash-safe, Redis-compatible key-value database with an LSM-tree engine, written from scratch in Go.
A learning and portfolio project: not audited for production use.

## Highlights
- RESP2 server (`redis-cli` and Redis client libraries work): strings, TTLs, `SCAN`, `MSET`/`MGET`, `INCR` family.
- Durable by default (`fsync=always`, group commit). Tested with 3,000 real `SIGKILL` iterations under 8 concurrent writers: 0 acknowledged writes lost.
- Own WAL, skip-list memtable, SSTables with Bloom filters, block cache, leveled and size-tiered compaction, MANIFEST recovery, backpressure.
- Leader/follower replication, and a Raft cluster mode (3+ nodes; verified with a deterministic simulator and real-process leader kills).
- Live Inspector web UI, Docker image (16.2 MB), Compose file, install docs.

## Known limits
- Not audited; no TLS or authentication; Windows and macOS binaries are cross-compiled but untested.
- Raft mode has no log compaction or membership changes; its throughput was not benchmarked.
- Power-loss safety is verified with a fault-injecting filesystem, not on real hardware.

## Files
`nebuladb-v0.1.0-<os>-<arch>.tar.gz` (zip on Windows) contain `nebuladb`, `nebula` and `INSTALL.md`. Verify with `SHA256SUMS`.
Full documentation: README.md, docs/USE_IN_YOUR_PROJECT.md, docs/INSTALL.md, NOTES.md.
