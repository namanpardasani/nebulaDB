package raft

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// sim is a deterministic cluster simulator: logical time, a lossy delayed network
// with partitions, and crash/restart of nodes over their surviving storage.
type sim struct {
	t       *testing.T
	rng     *rand.Rand
	ids     []int
	nodes   map[int]*Node
	stores  map[int]Storage
	applied map[int][]Entry // durable state machine of each node (entries with data, plus index tracking)
	lastIdx map[int]uint64  // index of the last applied entry (incl. no-ops)
	down    map[int]bool
	cut     map[[2]int]bool
	pending []delivery
	now     int
	drop    float64
	leaders map[uint64]int // term -> leader id (election safety)
	seen    map[uint64]Entry
	base    map[[2]uint64]uint64 // (node, term) -> commit index when first seen as leader
}

type delivery struct {
	at int
	m  Message
}

func newSim(t *testing.T, seed int64, n int) *sim {
	s := &sim{t: t, rng: rand.New(rand.NewSource(seed)), nodes: map[int]*Node{}, stores: map[int]Storage{}, applied: map[int][]Entry{},
		lastIdx: map[int]uint64{}, down: map[int]bool{}, cut: map[[2]int]bool{}, leaders: map[uint64]int{}, seen: map[uint64]Entry{}, base: map[[2]uint64]uint64{}}
	for i := 1; i <= n; i++ {
		s.ids = append(s.ids, i)
	}
	for _, id := range s.ids {
		s.stores[id] = &MemStorage{}
		s.start(id)
	}
	return s
}

func (s *sim) start(id int) {
	id2 := id
	n, err := New(Config{ID: id, Peers: s.ids, ElectionTicks: 10, HeartbeatTicks: 2, Storage: s.stores[id], Applied: s.lastIdx[id],
		MaxBatch: 3, Rand: rand.New(rand.NewSource(s.rng.Int63())),
		Send: func(m Message) { s.send(m) },
		Apply: func(e Entry) {
			if e.Index != s.lastIdx[id2]+1 {
				s.t.Fatalf("node %d applied index %d after %d", id2, e.Index, s.lastIdx[id2])
			}
			s.lastIdx[id2] = e.Index
			if prev, ok := s.seen[e.Index]; ok && (prev.Term != e.Term || string(prev.Data) != string(e.Data)) {
				s.t.Fatalf("STATE MACHINE SAFETY: index %d applied as (%d,%q) and (%d,%q)", e.Index, prev.Term, prev.Data, e.Term, e.Data)
			}
			s.seen[e.Index] = e
			if len(e.Data) > 0 {
				s.applied[id2] = append(s.applied[id2], e)
			}
		}})
	if err != nil {
		s.t.Fatal(err)
	}
	s.nodes[id] = n
	s.down[id] = false
}

func (s *sim) crash(id int)   { s.down[id] = true }
func (s *sim) restart(id int) { s.start(id) }

func (s *sim) linked(a, b int) bool { return !s.cut[[2]int{a, b}] && !s.cut[[2]int{b, a}] }

func (s *sim) send(m Message) {
	if s.down[m.From] || s.down[m.To] || !s.linked(m.From, m.To) || s.rng.Float64() < s.drop {
		return
	}
	// copy entries: the network must not alias the sender's log
	m.Entries = append([]Entry(nil), m.Entries...)
	s.pending = append(s.pending, delivery{at: s.now + s.rng.Intn(4), m: m})
}

// step advances the world by one tick.
func (s *sim) step() {
	s.now++
	for _, id := range s.ids {
		if !s.down[id] {
			s.nodes[id].Tick()
		}
	}
	var keep []delivery
	due := s.pending
	s.pending = nil
	for _, d := range due {
		if d.at > s.now {
			keep = append(keep, d)
			continue
		}
		if s.down[d.m.To] || !s.linked(d.m.From, d.m.To) {
			continue
		}
		s.nodes[d.m.To].Step(d.m)
	}
	s.pending = append(s.pending, keep...)
	for _, id := range s.ids {
		if !s.down[id] {
			s.nodes[id].DrainApply()
			st := s.nodes[id].Status()
			if st.Failed != nil {
				s.t.Fatalf("node %d halted: %v", id, st.Failed)
			}
			if st.Role == Leader {
				if prev, ok := s.leaders[st.Term]; ok && prev != id {
					s.t.Fatalf("ELECTION SAFETY: nodes %d and %d are both leader in term %d", prev, id, st.Term)
				}
				s.leaders[st.Term] = id
				// Commit rule (Raft paper 5.4.2): a leader advances its commit index only by
				// counting replicas of an entry from ITS OWN term, so after the election its
				// commit index may only move to or past its first own-term entry (the no-op).
				nd := s.nodes[id]
				nd.mu.Lock()
				noop := uint64(len(nd.log) - 1)
				for noop > 1 && nd.log[noop-1].Term == st.Term {
					noop--
				}
				nd.mu.Unlock()
				key := [2]uint64{uint64(id), st.Term}
				if b, seen := s.base[key]; !seen {
					s.base[key] = st.Commit
				} else if st.Commit > b && st.Commit < noop {
					s.t.Fatalf("COMMIT RULE: leader %d (term %d) advanced commit to %d before its own-term entry %d", id, st.Term, st.Commit, noop)
				}
			}
		}
	}
}

func (s *sim) run(n int) {
	for i := 0; i < n; i++ {
		s.step()
	}
}

func (s *sim) leader() (int, bool) {
	best, bt := 0, uint64(0)
	for _, id := range s.ids {
		if s.down[id] {
			continue
		}
		if st := s.nodes[id].Status(); st.Role == Leader && st.Term >= bt {
			best, bt = id, st.Term
		}
	}
	return best, best != 0
}

func (s *sim) heal() {
	s.cut = map[[2]int]bool{}
	s.drop = 0
	for _, id := range s.ids {
		if s.down[id] {
			s.restart(id)
		}
	}
}

func (s *sim) waitLeader(max int) int {
	for i := 0; i < max; i++ {
		s.step()
		if id, ok := s.leader(); ok {
			// require a stable one: still leader after a few more ticks
			s.run(5)
			if id2, ok2 := s.leader(); ok2 && id2 == id {
				return id
			}
		}
	}
	s.t.Fatal("no leader elected")
	return 0
}

func TestElectsOneLeaderAndReplicates(t *testing.T) {
	s := newSim(t, 1, 3)
	l := s.waitLeader(200)
	for i := 0; i < 20; i++ {
		if _, _, err := s.nodes[l].Propose([]byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
		s.run(2)
	}
	s.run(40)
	for _, id := range s.ids {
		if len(s.applied[id]) != 20 {
			t.Fatalf("node %d applied %d entries, want 20", id, len(s.applied[id]))
		}
	}
	// followers refuse proposals
	for _, id := range s.ids {
		if id != l {
			if _, _, err := s.nodes[id].Propose([]byte("x")); err != ErrNotLeader {
				t.Fatalf("follower %d accepted a proposal: %v", id, err)
			}
		}
	}
}

func TestLeaderFailureElectsNewLeaderAndKeepsCommittedEntries(t *testing.T) {
	s := newSim(t, 2, 5)
	l := s.waitLeader(200)
	for i := 0; i < 10; i++ {
		s.nodes[l].Propose([]byte(fmt.Sprintf("a%d", i)))
	}
	s.run(30)
	s.crash(l)
	l2 := 0
	for i := 0; i < 400 && l2 == 0; i++ {
		s.step()
		if id, ok := s.leader(); ok && id != l {
			l2 = id
		}
	}
	if l2 == 0 {
		t.Fatal("no new leader after the old one crashed")
	}
	s.nodes[l2].Propose([]byte("after"))
	s.run(40)
	s.restart(l)
	s.run(80)
	for _, id := range s.ids {
		if len(s.applied[id]) != 11 || string(s.applied[id][10].Data) != "after" {
			t.Fatalf("node %d has %d entries", id, len(s.applied[id]))
		}
	}
}

func TestMinorityPartitionCannotCommit(t *testing.T) {
	s := newSim(t, 3, 5)
	l := s.waitLeader(200)
	// isolate the leader with one follower: a 2-node minority
	other := 0
	for _, id := range s.ids {
		if id != l {
			other = id
			break
		}
	}
	for _, id := range s.ids {
		if id != l && id != other {
			s.cut[[2]int{l, id}] = true
			s.cut[[2]int{other, id}] = true
		}
	}
	idx, _, err := s.nodes[l].Propose([]byte("doomed"))
	if err != nil {
		t.Fatal(err)
	}
	s.run(100)
	if s.nodes[l].Status().Commit >= idx {
		t.Fatal("a minority committed an entry")
	}
	if s.nodes[l].Status().Role == Leader {
		t.Fatal("CheckQuorum: the isolated leader should have stepped down")
	}
	if s.nodes[l].LeaseValid() {
		t.Fatal("isolated node still claims a read lease")
	}
	// the majority elects its own leader and commits; after healing, "doomed" must be gone
	var ml int
	for _, id := range s.ids {
		if id != l && id != other {
			if st := s.nodes[id].Status(); st.Role == Leader {
				ml = id
			}
		}
	}
	if ml == 0 {
		t.Fatal("majority side has no leader")
	}
	s.nodes[ml].Propose([]byte("kept"))
	s.run(40)
	s.heal()
	s.run(120)
	for _, id := range s.ids {
		if len(s.applied[id]) != 1 || string(s.applied[id][0].Data) != "kept" {
			t.Fatalf("node %d applied %v", id, s.applied[id])
		}
	}
}

func TestPreVoteIsolatedNodeDoesNotInflateTerm(t *testing.T) {
	s := newSim(t, 4, 3)
	l := s.waitLeader(200)
	iso := 0
	for _, id := range s.ids {
		if id != l {
			iso = id
			break
		}
	}
	term0 := s.nodes[l].Status().Term
	for _, id := range s.ids {
		if id != iso {
			s.cut[[2]int{iso, id}] = true
		}
	}
	s.run(300) // many election timeouts
	if got := s.nodes[iso].Status().Term; got != term0 {
		t.Fatalf("isolated node's term grew from %d to %d (PreVote should prevent that)", term0, got)
	}
	s.cut = map[[2]int]bool{}
	s.run(60)
	if got, ok := s.leader(); !ok || got != l {
		t.Fatalf("rejoining node disrupted the leader: leader now %d (ok=%v), was %d", got, ok, l)
	}
}

func TestSingleNodeClusterCommitsAlone(t *testing.T) {
	s := newSim(t, 5, 1)
	l := s.waitLeader(100)
	s.nodes[l].Propose([]byte("solo"))
	s.run(5)
	if len(s.applied[1]) != 1 {
		t.Fatalf("applied %v", s.applied[1])
	}
}

// TestChaos throws random partitions, message loss, delays, crashes and restarts at
// 3- and 5-node clusters and checks the Raft safety properties plus durability of
// every entry that was ever applied anywhere.
func TestChaos(t *testing.T) {
	seeds := 60
	if testing.Short() {
		seeds = 12
	}
	if v := os.Getenv("NEBULA_RAFT_SEEDS"); v != "" {
		fmt.Sscan(v, &seeds)
	}
	for seed := 0; seed < seeds; seed++ {
		n := 3 + 2*(seed%2)
		t.Run(fmt.Sprintf("seed%d_n%d", seed, n), func(t *testing.T) {
			s := newSim(t, int64(seed)*1000+7, n)
			proposed := 0
			for i := 0; i < 3000; i++ {
				s.step()
				switch r := s.rng.Float64(); {
				case r < 0.03: // random partition
					s.cut = map[[2]int]bool{}
					for _, a := range s.ids {
						for _, b := range s.ids {
							if a < b && s.rng.Intn(3) == 0 {
								s.cut[[2]int{a, b}] = true
							}
						}
					}
				case r < 0.04:
					s.cut = map[[2]int]bool{}
				case r < 0.05:
					s.drop = s.rng.Float64() * 0.3
				case r < 0.06:
					id := s.ids[s.rng.Intn(n)]
					if !s.down[id] {
						s.crash(id)
					}
				case r < 0.08:
					id := s.ids[s.rng.Intn(n)]
					if s.down[id] {
						s.restart(id)
					}
				case r < 0.3:
					id := s.ids[s.rng.Intn(n)]
					if !s.down[id] {
						if _, _, err := s.nodes[id].Propose([]byte(fmt.Sprintf("s%d-%d", seed, proposed))); err == nil {
							proposed++
						}
					}
				}
			}
			everApplied := len(s.seen)
			s.heal()
			s.waitLeader(2000)
			l, _ := s.leader()
			s.nodes[l].Propose([]byte("final"))
			s.run(1200)
			// every node converged to the same applied sequence
			ref := s.applied[s.ids[0]]
			for _, id := range s.ids {
				got := s.applied[id]
				if len(got) != len(ref) {
					t.Fatalf("node %d applied %d entries, node %d applied %d", id, len(got), s.ids[0], len(ref))
				}
				for i := range got {
					if got[i].Index != ref[i].Index || got[i].Term != ref[i].Term || string(got[i].Data) != string(ref[i].Data) {
						t.Fatalf("divergence at position %d between nodes %d and %d", i, id, s.ids[0])
					}
				}
			}
			// nothing that was ever applied anywhere has disappeared
			for idx, e := range s.seen {
				if e.Index != idx {
					t.Fatal("bad seen map")
				}
			}
			if len(s.seen) < everApplied || string(ref[len(ref)-1].Data) != "final" {
				t.Fatalf("entries lost: seen %d -> %d, last=%q", everApplied, len(s.seen), ref[len(ref)-1].Data)
			}
		})
	}
}

func TestFileStorageRoundTripAndTornTail(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "raft")
	fs, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.SaveState(7, 3); err != nil {
		t.Fatal(err)
	}
	es := []Entry{{1, 1, nil}, {1, 2, []byte("a")}, {2, 3, []byte("bb")}}
	if err := fs.Append(es); err != nil {
		t.Fatal(err)
	}
	if err := fs.TruncateFrom(3); err != nil {
		t.Fatal(err)
	}
	if err := fs.Append([]Entry{{3, 3, []byte("c")}}); err != nil {
		t.Fatal(err)
	}
	fs.Close()

	// append garbage = a torn record
	f, _ := os.OpenFile(filepath.Join(dir, "log"), os.O_APPEND|os.O_WRONLY, 0o644)
	f.Write([]byte{0xFF, 0xFF, 0xFF, 0x7F, 1, 2, 3})
	f.Close()

	fs2, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer fs2.Close()
	term, voted, _ := fs2.LoadState()
	if term != 7 || voted != 3 {
		t.Fatalf("state %d %d", term, voted)
	}
	got, err := fs2.LoadLog()
	if err != nil || len(got) != 3 || got[2].Term != 3 || string(got[2].Data) != "c" || len(got[0].Data) != 0 {
		t.Fatalf("log %v %v", got, err)
	}
	// still appendable after the torn tail was cut
	if err := fs2.Append([]Entry{{3, 4, []byte("d")}}); err != nil {
		t.Fatal(err)
	}
	got, _ = fs2.LoadLog()
	if len(got) != 4 {
		t.Fatalf("after append: %d entries", len(got))
	}
}
