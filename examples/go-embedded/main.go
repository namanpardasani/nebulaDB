// Using NebulaDB as an embedded library: no server, no network, the database
// lives inside your Go program and stores its files in a directory.
//
//	go run ./examples/go-embedded
package main

import (
	"fmt"
	"log"
	"os"
	"time"

	"github.com/naman/nebuladb/pkg/nebuladb"
)

func main() {
	dir, err := os.MkdirTemp("", "nebula-embedded-")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir) // the example cleans up after itself; a real app keeps its directory

	db, err := nebuladb.Open(dir, nil) // nil = safest defaults (fsync on every write)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	must(db.Set([]byte("user:1"), []byte("naman")))
	v, err := db.Get([]byte("user:1"))
	must(err)
	fmt.Println("user:1 ->", string(v))

	must(db.SetTTL([]byte("session:abc"), []byte("logged-in"), 5*time.Second))
	ttl, ok, err := db.TTL([]byte("session:abc"))
	must(err)
	fmt.Println("session ttl:", ttl.Round(time.Second), "exists:", ok)

	for i := 0; i < 3; i++ {
		_, err := db.Incr([]byte("page:views"), 1)
		must(err)
	}
	n, err := db.Incr([]byte("page:views"), 0)
	must(err)
	fmt.Println("page views:", n)

	keys, _, err := db.Keys(nil, 10)
	must(err)
	for _, k := range keys {
		fmt.Println("key:", string(k))
	}
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
