"""Using NebulaDB from Python with the normal `redis` library.

    pip install redis
    bin/nebuladb -dir ./data            # in another terminal
    python3 examples/python/app.py      # NEBULA_ADDR=host:port to use another address
"""
import os
import redis

host, _, port = os.environ.get("NEBULA_ADDR", "127.0.0.1:6380").partition(":")
db = redis.Redis(host=host, port=int(port), decode_responses=True)

print("ping:", db.ping())

# Plain key/value
db.set("user:1", "naman")
print("user:1 ->", db.get("user:1"))

# Expiring key (gone after 5 seconds)
db.set("session:abc", "logged-in", ex=5)
print("session ttl:", db.ttl("session:abc"), "seconds")

# Counter (atomic)
for _ in range(3):
    db.incr("page:views")
print("page views:", db.get("page:views"))

# Several keys at once (all-or-nothing, even across a crash)
db.mset({"a": "1", "b": "2", "c": "3"})
print("mget:", db.mget(["a", "b", "c"]))

# Walk keys in sorted order
print("keys:", sorted(db.scan_iter(match="user:*")))

# Delete
db.delete("user:1")
print("user:1 after delete ->", db.get("user:1"))
