// Package raft is a from-scratch implementation of the Raft consensus algorithm
// (Ongaro and Ousterhout, "In Search of an Understandable Consensus Algorithm").
//
// What is implemented: leader election with randomised timeouts, log replication
// with the consistency check and fast backtracking, the commit rule (a leader
// only commits entries of its own term by counting replicas), persistence of
// term / vote / log before any message that depends on them is sent, PreVote
// (a partitioned node cannot inflate terms and disrupt a healthy cluster),
// CheckQuorum (a leader that cannot reach a majority steps down) and a
// time-based leader lease for reads.
//
// What is NOT implemented: log compaction / snapshots (the log only grows) and
// membership changes (the peer set is fixed at start). See NOTES.md.
//
// Design: the Node is a state machine driven by three calls: Tick (the passage
// of time), Step (a message arrived) and Propose (a client wants to append).
// It owns no goroutines and no timers; Run wires it to real time. That makes
// the algorithm deterministic and lets tests simulate partitions, delays and
// crashes exactly.
package raft

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
)

// Entry is one log record. Index starts at 1. Data == nil is the no-op a new
// leader appends to commit entries from earlier terms.
type Entry struct {
	Term  uint64
	Index uint64
	Data  []byte
}

// MsgType identifies a message.
type MsgType uint8

// Message types.
const (
	MsgPreVote MsgType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
)

// Message is the only thing nodes exchange.
type Message struct {
	Type MsgType
	From int
	To   int
	Term uint64

	// vote / pre-vote requests
	LastLogIndex uint64
	LastLogTerm  uint64
	// append
	PrevIndex uint64
	PrevTerm  uint64
	Entries   []Entry
	Commit    uint64
	// responses
	Success    bool
	MatchIndex uint64
	Hint       uint64 // on a rejected append: where the leader should retry from
}

// Role of a node.
type Role int

// Roles.
const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[r]
}

// Storage persists the parts of the state Raft requires to survive a crash.
// Every method must be durable (fsync'd) when it returns.
type Storage interface {
	LoadState() (term uint64, votedFor int, err error)
	SaveState(term uint64, votedFor int) error
	LoadLog() ([]Entry, error)
	Append(entries []Entry) error
	// TruncateFrom deletes the entry at index and everything after it.
	TruncateFrom(index uint64) error
}

// Config configures a Node.
type Config struct {
	ID    int
	Peers []int // every node id in the cluster, including ID

	// Time is measured in ticks. A follower starts an election after a random
	// number of ticks in [ElectionTicks, 2*ElectionTicks) without hearing from a
	// leader; a leader sends heartbeats every HeartbeatTicks.
	ElectionTicks  int
	HeartbeatTicks int

	Storage Storage
	// Send hands a message to the network. It is called with the node's lock held
	// and must not block or call back into the node. Loss is fine.
	Send func(Message)
	// Apply is invoked, in log order, once per committed entry (including no-ops
	// with Data == nil), from DrainApply.
	Apply func(Entry)
	// Applied is the index of the last entry the state machine has already
	// applied durably (0 for a fresh node); entries up to it are not re-delivered.
	Applied uint64
	// MaxBatch bounds entries per append message (default 256).
	MaxBatch int
	Rand     *rand.Rand
}

// Errors.
var (
	ErrNotLeader = errors.New("raft: not the leader")
	ErrStopped   = errors.New("raft: node halted after a storage error")
)

// Node is one Raft participant.
type Node struct {
	mu  sync.Mutex
	cfg Config
	id  int

	term     uint64
	votedFor int
	log      []Entry // log[0] is a dummy so that log[i].Index == i
	role     Role
	leader   int

	commit  uint64
	applied uint64

	electionElapsed  int
	electionTimeout  int
	heartbeatElapsed int
	quorumElapsed    int
	ticks            uint64

	votes    map[int]bool
	preVotes map[int]bool
	next     map[int]uint64
	match    map[int]uint64
	lastResp map[int]uint64 // tick of the last response from each peer (leader only)

	failed error
	notify chan struct{}
}

// New restores a node from its storage.
func New(cfg Config) (*Node, error) {
	if cfg.ElectionTicks <= 0 {
		cfg.ElectionTicks = 10
	}
	if cfg.HeartbeatTicks <= 0 {
		cfg.HeartbeatTicks = 2
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 256
	}
	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewSource(int64(cfg.ID)*7919 + 1))
	}
	found := false
	for _, p := range cfg.Peers {
		if p == cfg.ID {
			found = true
		}
	}
	if !found {
		return nil, fmt.Errorf("raft: node %d is not in its own peer list %v", cfg.ID, cfg.Peers)
	}
	term, voted, err := cfg.Storage.LoadState()
	if err != nil {
		return nil, err
	}
	entries, err := cfg.Storage.LoadLog()
	if err != nil {
		return nil, err
	}
	n := &Node{cfg: cfg, id: cfg.ID, term: term, votedFor: voted, log: []Entry{{}}, notify: make(chan struct{}, 1)}
	for i, e := range entries {
		if e.Index != uint64(i+1) {
			return nil, fmt.Errorf("raft: log is not contiguous at position %d (entry index %d)", i+1, e.Index)
		}
		n.log = append(n.log, e)
	}
	if cfg.Applied > n.lastIndex() {
		return nil, fmt.Errorf("raft: state machine applied index %d is beyond the log (%d): the log was lost", cfg.Applied, n.lastIndex())
	}
	n.applied, n.commit = cfg.Applied, cfg.Applied
	n.resetElection()
	return n, nil
}

func (n *Node) lastIndex() uint64 { return n.log[len(n.log)-1].Index }
func (n *Node) lastTerm() uint64  { return n.log[len(n.log)-1].Term }
func (n *Node) quorum() int       { return len(n.cfg.Peers)/2 + 1 }
func (n *Node) termAt(i uint64) uint64 {
	if i >= uint64(len(n.log)) {
		return 0
	}
	return n.log[i].Term
}

func (n *Node) fail(err error) {
	if n.failed == nil {
		n.failed = err
	}
}

func (n *Node) send(m Message) {
	m.From = n.id
	n.cfg.Send(m)
}

func (n *Node) resetElection() {
	n.electionElapsed = 0
	n.electionTimeout = n.cfg.ElectionTicks + n.cfg.Rand.Intn(n.cfg.ElectionTicks)
}

// hasLeader: "I have recently heard from a leader (or am one)". Used to refuse to
// help depose a healthy leader.
func (n *Node) hasLeader() bool {
	return n.role == Leader || (n.leader != 0 && n.electionElapsed < n.cfg.ElectionTicks)
}

func (n *Node) persistState() {
	if err := n.cfg.Storage.SaveState(n.term, n.votedFor); err != nil {
		n.fail(err)
	}
}

func (n *Node) becomeFollower(term uint64, leader int) {
	if term > n.term {
		n.term, n.votedFor = term, 0
		n.persistState()
	}
	n.role, n.leader = Follower, leader
	n.votes, n.preVotes = nil, nil
	n.resetElection()
}

// ---------------------------------------------------------------- time

// Tick advances logical time by one tick.
func (n *Node) Tick() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.failed != nil {
		return
	}
	n.ticks++
	switch n.role {
	case Leader:
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.cfg.HeartbeatTicks {
			n.heartbeatElapsed = 0
			n.broadcastAppend()
		}
		// CheckQuorum: a leader cut off from the majority must stop acting as leader.
		n.quorumElapsed++
		if n.quorumElapsed >= n.cfg.ElectionTicks {
			n.quorumElapsed = 0
			if n.activePeers(uint64(n.cfg.ElectionTicks)) < n.quorum() {
				n.becomeFollower(n.term, 0)
			}
		}
	default:
		n.electionElapsed++
		if n.electionElapsed >= n.electionTimeout {
			n.startPreVote()
		}
	}
}

// activePeers counts this node plus the peers that responded within the last
// `within` ticks.
func (n *Node) activePeers(within uint64) int {
	c := 1
	for _, p := range n.cfg.Peers {
		if p != n.id && n.ticks-n.lastResp[p] <= within {
			c++
		}
	}
	return c
}

// ---------------------------------------------------------------- elections

func (n *Node) startPreVote() {
	n.role, n.leader = PreCandidate, 0
	n.preVotes = map[int]bool{n.id: true}
	n.resetElection()
	if len(n.preVotes) >= n.quorum() {
		n.startElection()
		return
	}
	for _, p := range n.cfg.Peers {
		if p != n.id {
			// The proposed term is NOT adopted: nothing is persisted or changed unless a quorum would vote.
			n.send(Message{Type: MsgPreVote, To: p, Term: n.term + 1, LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm()})
		}
	}
}

func (n *Node) startElection() {
	n.term++
	n.votedFor = n.id
	n.persistState()
	if n.failed != nil {
		return
	}
	n.role, n.leader = Candidate, 0
	n.votes = map[int]bool{n.id: true}
	n.resetElection()
	if len(n.votes) >= n.quorum() {
		n.becomeLeader()
		return
	}
	for _, p := range n.cfg.Peers {
		if p != n.id {
			n.send(Message{Type: MsgVote, To: p, Term: n.term, LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm()})
		}
	}
}

func (n *Node) upToDate(m Message) bool {
	return m.LastLogTerm > n.lastTerm() || (m.LastLogTerm == n.lastTerm() && m.LastLogIndex >= n.lastIndex())
}

func (n *Node) becomeLeader() {
	n.role, n.leader = Leader, n.id
	n.next, n.match, n.lastResp = map[int]uint64{}, map[int]uint64{}, map[int]uint64{}
	for _, p := range n.cfg.Peers {
		n.next[p] = n.lastIndex() + 1
		n.lastResp[p] = n.ticks // grace period
	}
	n.heartbeatElapsed, n.quorumElapsed = 0, 0
	// A new leader may not count replicas of old-term entries; committing a no-op of
	// its own term commits everything before it (Raft paper, section 5.4.2).
	n.appendLocal([]byte(nil))
	n.broadcastAppend()
}

func (n *Node) appendLocal(data []byte) uint64 {
	e := Entry{Term: n.term, Index: n.lastIndex() + 1, Data: data}
	if err := n.cfg.Storage.Append([]Entry{e}); err != nil {
		n.fail(err)
		return 0
	}
	n.log = append(n.log, e)
	n.match[n.id] = e.Index
	n.maybeCommit()
	return e.Index
}

// ---------------------------------------------------------------- messages

// Step delivers one message from the network.
func (n *Node) Step(m Message) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.failed != nil {
		return
	}
	switch m.Type {
	case MsgPreVote:
		n.handlePreVote(m)
		return
	case MsgPreVoteResp:
		if n.role == PreCandidate && m.Term == n.term+1 && m.Success {
			n.preVotes[m.From] = true
			if len(n.preVotes) >= n.quorum() {
				n.startElection()
			}
		}
		return
	}
	switch {
	case m.Term > n.term:
		if m.Type == MsgVote && n.hasLeader() {
			return // do not help depose a leader we can still hear
		}
		lead := 0
		if m.Type == MsgApp {
			lead = m.From
		}
		n.becomeFollower(m.Term, lead)
	case m.Term < n.term:
		if m.Type == MsgApp { // tell a stale leader that it is stale
			n.send(Message{Type: MsgAppResp, To: m.From, Term: n.term})
		}
		return
	}
	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		if n.role == Candidate && m.Success {
			n.votes[m.From] = true
			if len(n.votes) >= n.quorum() {
				n.becomeLeader()
			}
		}
	case MsgApp:
		n.handleAppend(m)
	case MsgAppResp:
		n.handleAppendResp(m)
	}
}

func (n *Node) handlePreVote(m Message) {
	grant := m.Term > n.term && !n.hasLeader() && n.upToDate(m)
	n.send(Message{Type: MsgPreVoteResp, To: m.From, Term: m.Term, Success: grant})
}

func (n *Node) handleVote(m Message) {
	grant := (n.votedFor == 0 || n.votedFor == m.From) && n.upToDate(m)
	if grant {
		n.votedFor = m.From
		n.persistState()
		if n.failed != nil {
			return
		}
		n.resetElection()
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Term: n.term, Success: grant})
}

func (n *Node) handleAppend(m Message) {
	// A valid append for our term identifies the leader.
	n.role, n.leader = Follower, m.From
	n.electionElapsed = 0
	reject := func(hint uint64) {
		n.send(Message{Type: MsgAppResp, To: m.From, Term: n.term, Success: false, Hint: hint})
	}
	if m.PrevIndex > n.lastIndex() {
		reject(n.lastIndex() + 1)
		return
	}
	if n.termAt(m.PrevIndex) != m.PrevTerm {
		// Skip back over the whole conflicting term in one step.
		i := m.PrevIndex
		t := n.termAt(i)
		for i > 1 && n.termAt(i-1) == t {
			i--
		}
		reject(i)
		return
	}
	var fresh []Entry
	for k, e := range m.Entries {
		if e.Index <= n.lastIndex() {
			if n.log[e.Index].Term == e.Term {
				continue // already have it
			}
			// Conflict: our suffix from here was never committed (committed entries never conflict).
			if e.Index <= n.commit {
				n.fail(fmt.Errorf("raft: leader tried to overwrite committed entry %d", e.Index))
				return
			}
			if err := n.cfg.Storage.TruncateFrom(e.Index); err != nil {
				n.fail(err)
				return
			}
			n.log = n.log[:e.Index]
		}
		fresh = m.Entries[k:]
		break
	}
	if len(fresh) > 0 {
		if err := n.cfg.Storage.Append(fresh); err != nil {
			n.fail(err)
			return
		}
		n.log = append(n.log, fresh...)
	}
	matched := m.PrevIndex + uint64(len(m.Entries))
	if m.Commit > n.commit {
		c := m.Commit
		if matched < c {
			c = matched
		}
		if c > n.commit {
			n.commit = c
			n.signal()
		}
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Term: n.term, Success: true, MatchIndex: matched})
}

func (n *Node) handleAppendResp(m Message) {
	if n.role != Leader {
		return
	}
	n.lastResp[m.From] = n.ticks
	if m.Success {
		if m.MatchIndex > n.match[m.From] {
			n.match[m.From] = m.MatchIndex
			n.maybeCommit()
		}
		// next must always be past what the follower has confirmed. (A rejection can lower
		// next below match; without this repair a follower that already has the entries
		// keeps being sent the same stale batch and answering it: an endless ping-pong.)
		if n.next[m.From] < m.MatchIndex+1 {
			n.next[m.From] = m.MatchIndex + 1
		} else if m.MatchIndex+1 < n.next[m.From] && m.MatchIndex < n.match[m.From] {
			// stale response: ignore it, do not re-send
			return
		}
		if n.next[m.From] <= n.lastIndex() {
			n.sendAppend(m.From)
		}
		return
	}
	nx := m.Hint
	if nx < 1 {
		nx = 1
	}
	if nx < n.next[m.From] {
		n.next[m.From] = nx
	} else if n.next[m.From] > 1 {
		n.next[m.From]--
	}
	n.sendAppend(m.From)
}

func (n *Node) sendAppend(p int) {
	nx := n.next[p]
	prev := nx - 1
	hi := n.lastIndex()
	if hi-prev > uint64(n.cfg.MaxBatch) {
		hi = prev + uint64(n.cfg.MaxBatch)
	}
	var es []Entry
	if hi > prev {
		es = append(es, n.log[nx:hi+1]...)
	}
	n.send(Message{Type: MsgApp, To: p, Term: n.term, PrevIndex: prev, PrevTerm: n.termAt(prev), Entries: es, Commit: n.commit})
}

func (n *Node) broadcastAppend() {
	for _, p := range n.cfg.Peers {
		if p != n.id {
			n.sendAppend(p)
		}
	}
}

// maybeCommit advances the commit index to the highest index replicated on a
// majority whose entry is from the current term.
func (n *Node) maybeCommit() {
	ms := make([]uint64, 0, len(n.cfg.Peers))
	for _, p := range n.cfg.Peers {
		ms = append(ms, n.match[p])
	}
	sort.Slice(ms, func(i, j int) bool { return ms[i] > ms[j] })
	idx := ms[n.quorum()-1]
	if idx > n.commit && n.termAt(idx) == n.term {
		n.commit = idx
		n.signal()
		n.broadcastAppend() // tell followers promptly
	}
}

func (n *Node) signal() {
	select {
	case n.notify <- struct{}{}:
	default:
	}
}

// ---------------------------------------------------------------- client side

// Propose appends data to the log if this node is the leader and returns the
// entry's index and term. It does not wait for commit.
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.failed != nil {
		return 0, 0, ErrStopped
	}
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	idx := n.appendLocal(data)
	if n.failed != nil {
		return 0, 0, ErrStopped
	}
	n.broadcastAppend()
	return idx, n.term, nil
}

// Status is a snapshot of the node's state.
type Status struct {
	ID      int
	Role    Role
	Term    uint64
	Leader  int
	Commit  uint64
	Applied uint64
	Last    uint64
	Failed  error
}

// Status returns the current state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{n.id, n.role, n.term, n.leader, n.commit, n.applied, n.lastIndex(), n.failed}
}

// LeaseValid reports whether this node may serve linearizable reads from its own
// state: it is the leader and a majority answered it within the last half election
// timeout. Followers wait a full election timeout of silence before voting for
// anyone else, so no other leader can have been elected yet. The argument
// assumes clock RATES (not absolute time) are within a small factor of each other.
func (n *Node) LeaseValid() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.failed == nil && n.role == Leader && n.activePeers(uint64(n.cfg.ElectionTicks/2)) >= n.quorum()
}

// ReadIndex returns the commit index a read must wait for (applied >= it)
// before it observes every write that was committed before the read began.
func (n *Node) ReadIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.commit
}

// Notify is signalled whenever the commit index advances.
func (n *Node) Notify() <-chan struct{} { return n.notify }

// DrainApply delivers every committed-but-unapplied entry to cfg.Apply, in order.
// Apply runs without the node's lock, so a slow state machine never stalls
// heartbeats. Only one goroutine may call DrainApply at a time.
func (n *Node) DrainApply() {
	for {
		n.mu.Lock()
		if n.failed != nil || n.applied >= n.commit {
			n.mu.Unlock()
			return
		}
		e := n.log[n.applied+1]
		n.mu.Unlock()
		n.cfg.Apply(e)
		n.mu.Lock()
		n.applied = e.Index
		n.mu.Unlock()
	}
}
