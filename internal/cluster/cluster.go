package cluster

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/naman/nebuladb/internal/engine"
	"github.com/naman/nebuladb/internal/raft"
	"github.com/naman/nebuladb/internal/wal"
)

// markerKey records, in the SAME atomic engine batch as the data it describes,
// how far the state machine has applied: index (u64) | replicated clock (i64).
// That single batch is what makes "applied" crash-consistent: after a crash the
// engine contains exactly the entries up to the marker, no more and no fewer.
var markerKey = []byte(engine.InternalKeyPrefix + "raft-applied")

// Peer is one cluster member.
type Peer struct {
	ID         int
	RaftAddr   string // where its Raft transport listens
	ClientAddr string // where clients reach it (used for redirects)
}

// Options configures a Cluster.
type Options struct {
	ID         int
	Peers      []Peer
	Dir        string // directory for Raft's own files (state, log)
	DB         *engine.DB
	Clock      *Clock // the engine must have been opened with Clock.Now as its clock
	Log        *slog.Logger
	TickEvery  time.Duration // default 50 ms
	Election   int           // election ticks (default 10 => 0.5 to 1 s)
	Heartbeat  int           // heartbeat ticks (default 2)
	StaleReads bool          // serve reads from any node without a lease (may be stale)
	// ProposeTimeout bounds how long a write waits for commit (default 5 s). After a
	// timeout the outcome is UNKNOWN: the entry may still commit.
	ProposeTimeout time.Duration
	TimeEntryEvery time.Duration // how often the leader replicates the clock (default 1 s)
}

// Clock is the replicated clock the engine uses instead of the wall clock, so
// TTL decisions are the same on every node (see package comment).
type Clock struct{ ms atomic.Int64 }

// Now implements the engine's clock.
func (c *Clock) Now() int64 { return c.ms.Load() }

func (c *Clock) advance(to int64) {
	for {
		cur := c.ms.Load()
		if to <= cur || c.ms.CompareAndSwap(cur, to) {
			return
		}
	}
}

// NotLeaderError tells a client where the leader is (if this node knows).
type NotLeaderError struct{ Leader string }

// RESPError is the reply sent to the client (see server.engErr).
func (e *NotLeaderError) RESPError() string { return e.Error() }

func (e *NotLeaderError) Error() string {
	if e.Leader == "" {
		return "NOTLEADER no leader is known right now (election in progress); retry shortly"
	}
	return "NOTLEADER " + e.Leader
}

// ErrOutcomeUnknown: the write was proposed but not seen committed in time.
var ErrOutcomeUnknown = errors.New("write outcome unknown: it was proposed but not confirmed committed in time (it may still be applied)")

// ErrLeadershipLost: this node stopped being leader before the entry committed.
var ErrLeadershipLost = errors.New("leadership changed before the write committed; it was not applied by this node (retry)")

type result struct {
	val any
	err error
}

type waiter struct {
	term uint64
	ch   chan result
}

// Cluster is one node of a Raft-replicated NebulaDB.
type Cluster struct {
	opts    Options
	node    *raft.Node
	tr      *Transport
	fs      *raft.FileStorage
	db      *engine.DB
	clock   *Clock
	log     *slog.Logger
	clients map[int]string

	mu      sync.Mutex
	waiters map[uint64]waiter

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Open starts this node. The engine must already be open (with Clock.Now as its
// clock). Open reads the applied-index marker from the engine and resumes Raft
// from there.
func Open(o Options) (*Cluster, error) {
	if o.TickEvery <= 0 {
		o.TickEvery = 50 * time.Millisecond
	}
	if o.Election <= 0 {
		o.Election = 10
	}
	if o.Heartbeat <= 0 {
		o.Heartbeat = 2
	}
	if o.ProposeTimeout <= 0 {
		o.ProposeTimeout = 5 * time.Second
	}
	if o.TimeEntryEvery <= 0 {
		o.TimeEntryEvery = time.Second
	}
	c := &Cluster{opts: o, db: o.DB, clock: o.Clock, log: o.Log, clients: map[int]string{}, waiters: map[uint64]waiter{}}
	addrs := map[int]string{}
	var ids []int
	for _, p := range o.Peers {
		addrs[p.ID] = p.RaftAddr
		c.clients[p.ID] = p.ClientAddr
		ids = append(ids, p.ID)
	}
	// Resume point: what the engine says it has applied.
	var applied uint64
	if v, ok, err := o.DB.Get(markerKey); err != nil {
		return nil, err
	} else if ok && len(v) == 16 {
		applied = binary.LittleEndian.Uint64(v)
		o.Clock.advance(int64(binary.LittleEndian.Uint64(v[8:])))
	}
	fs, err := raft.OpenFileStorage(o.Dir)
	if err != nil {
		return nil, err
	}
	c.fs = fs
	node, err := raft.New(raft.Config{ID: o.ID, Peers: ids, ElectionTicks: o.Election, HeartbeatTicks: o.Heartbeat,
		Storage: fs, Applied: applied, Send: func(m raft.Message) { c.tr.Send(m) }, Apply: c.apply})
	if err != nil {
		fs.Close()
		return nil, err
	}
	c.node = node
	// Messages can arrive the instant the listener is up; hold them until c.tr is set (Send uses it).
	ready := make(chan struct{})
	tr, err := NewTransport(o.ID, addrs, o.Log, func(m raft.Message) { <-ready; node.Step(m) })
	if err != nil {
		fs.Close()
		return nil, err
	}
	c.tr = tr
	close(ready)
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	c.wg.Add(2)
	go c.tickLoop(ctx)
	go c.applyLoop(ctx)
	o.Log.Info("raft node started", "id", o.ID, "peers", len(o.Peers), "applied", applied, "raft_addr", tr.Addr())
	return c, nil
}

// Close stops the node (the caller closes the engine afterwards).
func (c *Cluster) Close() {
	c.cancel()
	c.wg.Wait()
	c.tr.Close()
	c.fs.Close()
}

// Status exposes Raft's state.
func (c *Cluster) Status() raft.Status { return c.node.Status() }

func (c *Cluster) tickLoop(ctx context.Context) {
	defer c.wg.Done()
	t := time.NewTicker(c.opts.TickEvery)
	defer t.Stop()
	lastTime := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.node.Tick()
			// The leader replicates its clock so that TTLs keep advancing on every node.
			if time.Since(lastTime) >= c.opts.TimeEntryEvery {
				lastTime = time.Now()
				if st := c.node.Status(); st.Role == raft.Leader {
					_, _, _ = c.node.Propose(encodeCmd(opTime, time.Now().UnixMilli()))
				}
			}
		}
	}
}

func (c *Cluster) applyLoop(ctx context.Context) {
	defer c.wg.Done()
	t := time.NewTicker(c.opts.TickEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.node.Notify():
		case <-t.C:
		}
		c.node.DrainApply()
	}
}

// ---------------------------------------------------------------- state machine

// apply runs on one goroutine, in log order, on every node.
func (c *Cluster) apply(e raft.Entry) {
	if len(e.Data) == 0 {
		return // leader no-op
	}
	op, nowMs, args, err := decodeCmd(e.Data)
	var res result
	if err != nil {
		c.log.Error("raft: undecodable committed entry", "index", e.Index, "err", err)
		res = result{err: err}
	} else {
		c.clock.advance(nowMs)
		if op != opTime {
			res = c.eval(e.Index, op, args)
		}
	}
	c.mu.Lock()
	w, ok := c.waiters[e.Index]
	delete(c.waiters, e.Index)
	c.mu.Unlock()
	if ok {
		if w.term != e.Term {
			res = result{err: ErrLeadershipLost}
		}
		w.ch <- res
	}
}

func marker(index uint64, now int64) wal.Op {
	v := make([]byte, 16)
	binary.LittleEndian.PutUint64(v, index)
	binary.LittleEndian.PutUint64(v[8:], uint64(now))
	return wal.Op{Type: wal.OpPut, Key: markerKey, Value: v}
}

// commit writes ops plus the applied marker as one atomic engine batch. Failure
// to write is fatal: continuing would silently diverge from the other nodes.
func (c *Cluster) commit(index uint64, ops []wal.Op) {
	ops = append(ops, marker(index, c.clock.Now()))
	if err := c.db.Apply(ops); err != nil {
		panic(fmt.Sprintf("cluster: cannot apply committed entry %d to the local engine: %v", index, err))
	}
}

// eval computes the outcome of one command from this node's own state and writes it.
// It must be a pure function of (state, command, replicated clock).
func (c *Cluster) eval(index uint64, op byte, a [][]byte) result {
	now := c.clock.Now()
	switch op {
	case opSet:
		key, val, exp, flags := a[0], a[1], toI64(a[2]), a[3][0]
		ex, err := c.db.Exists(key)
		if err != nil {
			panic(err)
		}
		if (flags&flagNX != 0 && ex) || (flags&flagXX != 0 && !ex) {
			c.commit(index, nil)
			return result{val: false}
		}
		if flags&flagKeepTTL != 0 {
			exp = 0
			if ex {
				if ttl, err := c.db.TTL(key); err == nil && ttl > 0 {
					exp = now + ttl
				}
			}
		}
		c.commit(index, []wal.Op{{Type: wal.OpPut, Key: key, Value: val, ExpireAt: exp}})
		return result{val: true}
	case opMSet:
		ops := make([]wal.Op, 0, len(a)/2)
		for i := 0; i+1 < len(a); i += 2 {
			ops = append(ops, wal.Op{Type: wal.OpPut, Key: a[i], Value: a[i+1]})
		}
		c.commit(index, ops)
		return result{}
	case opDel:
		var ops []wal.Op
		seen := map[string]bool{}
		for _, k := range a {
			if seen[string(k)] {
				continue
			}
			seen[string(k)] = true
			if ex, err := c.db.Exists(k); err != nil {
				panic(err)
			} else if ex {
				ops = append(ops, wal.Op{Type: wal.OpDelete, Key: k})
			}
		}
		c.commit(index, ops)
		return result{val: len(ops)}
	case opIncr:
		key, delta := a[0], toI64(a[1])
		cur := int64(0)
		var exp int64
		v, found, err := c.db.Get(key)
		if err != nil {
			panic(err)
		}
		if found {
			n, perr := strconv.ParseInt(string(v), 10, 64)
			if perr != nil {
				c.commit(index, nil)
				return result{err: engine.ErrNotInteger}
			}
			cur = n
			if ttl, err := c.db.TTL(key); err == nil && ttl > 0 {
				exp = now + ttl
			}
		}
		if (delta > 0 && cur > 1<<63-1-delta) || (delta < 0 && cur < -1<<63-delta) {
			c.commit(index, nil)
			return result{err: engine.ErrNotInteger}
		}
		cur += delta
		c.commit(index, []wal.Op{{Type: wal.OpPut, Key: key, Value: strconv.AppendInt(nil, cur, 10), ExpireAt: exp}})
		return result{val: cur}
	case opExpire:
		key, at := a[0], toI64(a[1])
		v, found, err := c.db.Get(key)
		if err != nil {
			panic(err)
		}
		if !found {
			c.commit(index, nil)
			return result{val: false}
		}
		c.commit(index, []wal.Op{{Type: wal.OpPut, Key: key, Value: v, ExpireAt: at}})
		return result{val: true}
	case opPersist:
		key := a[0]
		v, found, err := c.db.Get(key)
		if err != nil {
			panic(err)
		}
		ttl, _ := c.db.TTL(key)
		if !found || ttl <= 0 {
			c.commit(index, nil)
			return result{val: false}
		}
		c.commit(index, []wal.Op{{Type: wal.OpPut, Key: key, Value: v}})
		return result{val: true}
	case opFlush:
		if err := c.db.Flush(); err != nil { // idempotent, so safe to redo after a crash
			panic(err)
		}
		c.commit(index, nil)
		return result{}
	}
	return result{err: fmt.Errorf("unknown command %d", op)}
}

// ---------------------------------------------------------------- proposing and reading

func (c *Cluster) leaderAddr() string {
	if st := c.node.Status(); st.Leader != 0 {
		return c.clients[st.Leader]
	}
	return ""
}

func (c *Cluster) propose(op byte, args ...[]byte) (any, error) {
	data := encodeCmd(op, time.Now().UnixMilli(), args...)
	c.mu.Lock()
	idx, term, err := c.node.Propose(data)
	if err != nil {
		c.mu.Unlock()
		if errors.Is(err, raft.ErrNotLeader) {
			return nil, &NotLeaderError{Leader: c.leaderAddr()}
		}
		return nil, err
	}
	w := waiter{term: term, ch: make(chan result, 1)}
	c.waiters[idx] = w
	c.mu.Unlock()
	select {
	case r := <-w.ch:
		return r.val, r.err
	case <-time.After(c.opts.ProposeTimeout):
		c.mu.Lock()
		delete(c.waiters, idx)
		c.mu.Unlock()
		return nil, ErrOutcomeUnknown
	}
}

// readable gates a read: on the leader, require a valid lease and wait until the
// state machine has applied everything committed so far (so the read sees every
// write acknowledged before it started).
func (c *Cluster) readable() error {
	if c.opts.StaleReads {
		return nil
	}
	if !c.node.LeaseValid() {
		return &NotLeaderError{Leader: c.leaderAddr()}
	}
	want := c.node.ReadIndex()
	deadline := time.Now().Add(2 * time.Second)
	for c.node.Status().Applied < want {
		if time.Now().After(deadline) {
			return errors.New("read timed out waiting for the state machine to catch up")
		}
		time.Sleep(time.Millisecond)
	}
	return nil
}
