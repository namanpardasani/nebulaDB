package cluster

import (
	"fmt"

	"github.com/naman/nebuladb/internal/engine"
	"github.com/naman/nebuladb/internal/raft"
)

// Engine is the engine.Engine the server uses on a clustered node. Writes go
// through Raft; reads are served locally under a leader lease (or from any node
// with StaleReads).
type Engine struct {
	engine.Engine // the local engine; read methods are wrapped below
	C             *Cluster
}

// NewEngine wraps local.
func NewEngine(c *Cluster, local engine.Engine) *Engine { return &Engine{Engine: local, C: c} }

func (e *Engine) Get(k []byte) ([]byte, bool, error) {
	if err := e.C.readable(); err != nil {
		return nil, false, err
	}
	return e.Engine.Get(k)
}

func (e *Engine) Exists(k []byte) (bool, error) {
	if err := e.C.readable(); err != nil {
		return false, err
	}
	return e.Engine.Exists(k)
}

func (e *Engine) TTL(k []byte) (int64, error) {
	if err := e.C.readable(); err != nil {
		return 0, err
	}
	return e.Engine.TTL(k)
}

func (e *Engine) Scan(start []byte, limit int) ([][]byte, []byte, error) {
	if err := e.C.readable(); err != nil {
		return nil, nil, err
	}
	return e.Engine.Scan(start, limit)
}

func (e *Engine) ApproxSize() (int64, error) {
	if err := e.C.readable(); err != nil {
		return 0, err
	}
	return e.Engine.ApproxSize()
}

// MGet implements engine.MultiGetter.
func (e *Engine) MGet(keys [][]byte) ([][]byte, []bool, error) {
	if err := e.C.readable(); err != nil {
		return nil, nil, err
	}
	if mg, ok := e.Engine.(engine.MultiGetter); ok {
		return mg.MGet(keys)
	}
	vals, found := make([][]byte, len(keys)), make([]bool, len(keys))
	for i, k := range keys {
		v, ok, err := e.Engine.Get(k)
		if err != nil {
			return nil, nil, err
		}
		vals[i], found[i] = v, ok
	}
	return vals, found, nil
}

func (e *Engine) Set(k, v []byte, o engine.SetOptions) (bool, error) {
	var flags byte
	if o.NX {
		flags |= flagNX
	}
	if o.XX {
		flags |= flagXX
	}
	if o.KeepTTL {
		flags |= flagKeepTTL
	}
	r, err := e.C.propose(opSet, k, v, i64(o.ExpireAtMs), []byte{flags})
	if err != nil {
		return false, err
	}
	return r.(bool), nil
}

func (e *Engine) MSet(pairs [][]byte) error {
	_, err := e.C.propose(opMSet, pairs...)
	return err
}

func (e *Engine) Del(keys [][]byte) (int, error) {
	r, err := e.C.propose(opDel, keys...)
	if err != nil {
		return 0, err
	}
	return r.(int), nil
}

func (e *Engine) SetExpiry(k []byte, atMs int64) (bool, error) {
	r, err := e.C.propose(opExpire, k, i64(atMs))
	if err != nil {
		return false, err
	}
	return r.(bool), nil
}

func (e *Engine) Persist(k []byte) (bool, error) {
	r, err := e.C.propose(opPersist, k)
	if err != nil {
		return false, err
	}
	return r.(bool), nil
}

func (e *Engine) IncrBy(k []byte, d int64) (int64, error) {
	r, err := e.C.propose(opIncr, k, i64(d))
	if err != nil {
		return 0, err
	}
	return r.(int64), nil
}

func (e *Engine) Flush() error {
	_, err := e.C.propose(opFlush)
	return err
}

// Stats adds the consensus state to INFO.
func (e *Engine) Stats() []engine.Stat {
	st := e.C.Status()
	role := map[raft.Role]string{raft.Follower: "follower", raft.PreCandidate: "follower", raft.Candidate: "candidate", raft.Leader: "leader"}[st.Role]
	return append(e.Engine.Stats(),
		engine.Stat{Name: "raft_id", Value: fmt.Sprint(st.ID)}, engine.Stat{Name: "raft_role", Value: role},
		engine.Stat{Name: "raft_term", Value: fmt.Sprint(st.Term)}, engine.Stat{Name: "raft_leader", Value: fmt.Sprint(st.Leader)},
		engine.Stat{Name: "raft_commit_index", Value: fmt.Sprint(st.Commit)}, engine.Stat{Name: "raft_applied_index", Value: fmt.Sprint(st.Applied)},
		engine.Stat{Name: "raft_last_index", Value: fmt.Sprint(st.Last)})
}

// Close stops consensus, then closes the local engine.
func (e *Engine) Close() error {
	e.C.Close()
	return e.Engine.Close()
}

var _ engine.Engine = (*Engine)(nil)
var _ engine.MultiGetter = (*Engine)(nil)
