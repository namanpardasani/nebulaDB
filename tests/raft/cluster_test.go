// Raft cluster tests with REAL processes (the actual nebuladb binary, 3 nodes),
// killed with SIGKILL.
//
//	go test ./tests/raft -count=1 -v
//
// Properties checked (see NOTES.md "Raft"):
//   - a write acknowledged by the cluster is on a majority and survives the death
//     of the leader, any number of times, as long as a majority is alive;
//   - INCR counters are exact: acknowledged increments are never lost, and the
//     final value never exceeds acknowledged + unknown-outcome increments;
//   - followers redirect (-NOTLEADER <client addr>) instead of accepting writes;
//   - with only a minority alive, nothing is acknowledged; the cluster recovers
//     when a majority returns;
//   - all three nodes converge to the same data.
package raft_test

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/naman/nebuladb/internal/resp"
)

var binPath string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "nebula-raft-bin")
	if err != nil {
		panic(err)
	}
	binPath = filepath.Join(dir, "nebuladb")
	if out, err := exec.Command("go", "build", "-o", binPath, "github.com/naman/nebuladb/cmd/nebuladb").CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build failed: %v\n%s", err, out)
		os.Exit(2)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

type node struct {
	id         int
	dir        string
	raftAddr   string
	clientAddr string
	cmd        *exec.Cmd
	done       chan struct{}
}

type cluster struct {
	t     *testing.T
	nodes []*node
	peers string
}

func freeAddrs(t *testing.T, n int) []string {
	var ls []net.Listener
	var out []string
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		out = append(out, l.Addr().String())
	}
	for _, l := range ls {
		l.Close()
	}
	return out
}

func newCluster(t *testing.T, stale bool) *cluster {
	root := t.TempDir()
	a := freeAddrs(t, 6)
	c := &cluster{t: t}
	var specs []string
	for i := 0; i < 3; i++ {
		n := &node{id: i + 1, dir: filepath.Join(root, fmt.Sprintf("n%d", i+1)), raftAddr: a[i], clientAddr: a[3+i]}
		c.nodes = append(c.nodes, n)
		specs = append(specs, fmt.Sprintf("%d=%s@%s", n.id, n.raftAddr, n.clientAddr))
	}
	c.peers = strings.Join(specs, ",")
	for _, n := range c.nodes {
		c.start(n, stale)
	}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			c.kill(n)
		}
	})
	return c
}

func (c *cluster) start(n *node, stale bool) {
	logf, err := os.OpenFile(n.dir+".log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		c.t.Fatal(err)
	}
	args := []string{"-dir", n.dir, "-addr", n.clientAddr, "-admin-addr", "", "-fsync", "always", "-memtable-size", "65536",
		"-raft-id", strconv.Itoa(n.id), "-raft-peers", c.peers, "-log-level", "info"}
	if stale {
		args = append(args, "-raft-stale-reads")
	}
	cmd := exec.Command(binPath, args...)
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	n.cmd, n.done = cmd, make(chan struct{})
	go func() { cmd.Wait(); logf.Close(); close(n.done) }()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if cl, err := dial(n.clientAddr); err == nil {
			cl.close()
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("node %d did not start; see %s.log", n.id, n.dir)
}

func (c *cluster) kill(n *node) {
	if n.cmd == nil {
		return
	}
	n.cmd.Process.Signal(syscall.SIGKILL)
	<-n.done
	n.cmd = nil
}

func (c *cluster) alive() (out []*node) {
	for _, n := range c.nodes {
		if n.cmd != nil {
			out = append(out, n)
		}
	}
	return
}

type client struct {
	c net.Conn
	r *resp.Reader
	w *resp.Writer
}

func dial(addr string) (*client, error) {
	c, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return nil, err
	}
	return &client{c, resp.NewReader(c), resp.NewWriter(c)}, nil
}
func (c *client) close() { c.c.Close() }
func (c *client) do(timeout time.Duration, args ...string) (resp.Value, error) {
	c.c.SetDeadline(time.Now().Add(timeout))
	bs := make([][]byte, len(args))
	for i, a := range args {
		bs[i] = []byte(a)
	}
	c.w.WriteCommand(bs...)
	if err := c.w.Flush(); err != nil {
		return resp.Value{}, err
	}
	return c.r.ReadValue()
}

// outcome of a cluster-level command.
type outcome int

const (
	acked   outcome = iota // the cluster confirmed it
	unknown                // it may or may not have been applied
	failed                 // definitely not applied (no leader, redirect exhausted)
)

// do sends a command to whichever node is the leader, following NOTLEADER hints,
// for up to `within`. An error reply or lost connection after the command was
// sent is "unknown", NOT "failed": the write may have been committed.
func (c *cluster) do(within time.Duration, args ...string) (outcome, resp.Value) {
	deadline := time.Now().Add(within)
	tried := 0
	for time.Now().Before(deadline) {
		alive := c.alive()
		if len(alive) == 0 {
			return failed, resp.Value{}
		}
		n := alive[tried%len(alive)]
		tried++
		cl, err := dial(n.clientAddr)
		if err != nil {
			continue
		}
		v, err := cl.do(8*time.Second, args...)
		cl.close()
		if err != nil {
			return unknown, v // sent, but no reply
		}
		if v.Kind == resp.KindError {
			s := string(v.Str)
			switch {
			case strings.HasPrefix(s, "NOTLEADER"):
				time.Sleep(20 * time.Millisecond)
				if f := strings.Fields(s); len(f) == 2 { // follow the redirect: try that node next
					for i, m := range alive {
						if m.clientAddr == f[1] {
							tried = i
						}
					}
				}
				continue
			case strings.Contains(s, "outcome unknown"), strings.Contains(s, "leadership changed"):
				return unknown, v
			}
			return failed, v
		}
		return acked, v
	}
	return failed, resp.Value{}
}

func (c *cluster) waitLeader(within time.Duration) {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if o, _ := c.do(2*time.Second, "SET", "__probe", "1"); o == acked {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatal("no leader became available")
}

func getFrom(t *testing.T, addr, key string) (string, bool) {
	cl, err := dial(addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	defer cl.close()
	v, err := cl.do(5*time.Second, "GET", key)
	if err != nil {
		t.Fatalf("GET %s: %v", key, err)
	}
	if v.Kind == resp.KindError {
		t.Fatalf("GET %s on %s: %s", key, addr, v.Str)
	}
	if v.Nil {
		return "", false
	}
	return string(v.Str), true
}

func TestFollowersRedirectAndClusterServesReads(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns processes")
	}
	c := newCluster(t, false)
	c.waitLeader(20 * time.Second)
	if o, _ := c.do(5*time.Second, "SET", "hello", "world"); o != acked {
		t.Fatal("write not acknowledged")
	}
	redirects, served := 0, 0
	for _, n := range c.nodes {
		cl, _ := dial(n.clientAddr)
		v, err := cl.do(5*time.Second, "GET", "hello")
		cl.close()
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case v.Kind == resp.KindError && strings.HasPrefix(string(v.Str), "NOTLEADER "):
			redirects++
			cl, _ := dial(n.clientAddr)
			w, _ := cl.do(5*time.Second, "SET", "x", "y")
			cl.close()
			if w.Kind != resp.KindError || !strings.HasPrefix(string(w.Str), "NOTLEADER") {
				t.Fatalf("follower accepted a write: %v", w)
			}
		case string(v.Str) == "world":
			served++
		default:
			t.Fatalf("unexpected reply %v", v)
		}
	}
	if served != 1 || redirects != 2 {
		t.Fatalf("expected 1 leader serving reads and 2 redirects, got %d and %d", served, redirects)
	}
	// features go through the replicated state machine, with TTL and conditional semantics
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"SET", "nx", "1", "NX"}, "OK"},
		{[]string{"SET", "nx", "2", "NX"}, ""}, // nil: condition failed
		{[]string{"INCR", "ctr"}, "1"},
		{[]string{"INCRBY", "ctr", "41"}, "42"},
		{[]string{"DEL", "nx", "nope"}, "1"},
	} {
		o, v := c.do(5*time.Second, tc.args...)
		if o != acked {
			t.Fatalf("%v: not acknowledged: %v", tc.args, v)
		}
		got := string(v.Str)
		if v.Kind == resp.KindInt {
			got = strconv.FormatInt(v.Int, 10)
		}
		if got != tc.want {
			t.Fatalf("%v = %q, want %q", tc.args, got, tc.want)
		}
	}
}

func TestLeaderKillsLoseNoAcknowledgedWrite(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns processes")
	}
	c := newCluster(t, true) // stale reads: so each node can be inspected locally at the end
	c.waitLeader(20 * time.Second)

	var mu sync.Mutex
	ackedKeys := map[string]string{}
	var incrAcked, incrUnknown, writes atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 1; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k, v := fmt.Sprintf("w%d:%d", w, i), strconv.Itoa(i)
				if o, _ := c.do(15*time.Second, "SET", k, v); o == acked {
					mu.Lock()
					ackedKeys[k] = v
					mu.Unlock()
					writes.Add(1)
				}
				switch o, _ := c.do(15*time.Second, "INCR", "counter"); o {
				case acked:
					incrAcked.Add(1)
				case unknown:
					incrUnknown.Add(1)
				}
			}
		}(w)
	}

	// Kill the leader 4 times, restarting the dead node each time (a majority is always alive).
	for round := 0; round < 4; round++ {
		time.Sleep(1500 * time.Millisecond)
		var victim *node
		for _, n := range c.alive() {
			cl, err := dial(n.clientAddr)
			if err != nil {
				continue
			}
			v, err := cl.do(3*time.Second, "SET", "__who", "1")
			cl.close()
			if err == nil && v.Kind != resp.KindError { // only the leader acknowledges
				victim = n
			}
		}
		if victim == nil {
			victim = c.alive()[0]
		}
		before := writes.Load()
		c.kill(victim)
		time.Sleep(700 * time.Millisecond)
		c.start(victim, true)
		t.Logf("round %d: SIGKILLed node %d (%d writes acknowledged so far, then restarted)", round, victim.id, before)
	}
	time.Sleep(1500 * time.Millisecond)
	close(stop)
	wg.Wait()
	c.waitLeader(20 * time.Second)

	// 1. every acknowledged write is on every node (wait for followers to catch up)
	var lastMissing int
	deadline := time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		lastMissing = 0
		for _, n := range c.nodes {
			for k, v := range ackedKeys {
				if got, ok := getFrom(t, n.clientAddr, k); !ok || got != v {
					lastMissing++
				}
			}
		}
		if lastMissing == 0 {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if lastMissing != 0 {
		t.Fatalf("%d (node, acknowledged key) pairs missing after leader kills", lastMissing)
	}
	// 2. counter: acknowledged <= final <= acknowledged + unknown, identical on every node
	var final int64 = -1
	for _, n := range c.nodes {
		s, _ := getFrom(t, n.clientAddr, "counter")
		v, _ := strconv.ParseInt(s, 10, 64)
		if final >= 0 && v != final {
			t.Fatalf("counter differs between nodes: %d vs %d", final, v)
		}
		final = v
	}
	if final < incrAcked.Load() || final > incrAcked.Load()+incrUnknown.Load() {
		t.Fatalf("counter %d outside [%d acknowledged, %d + %d unknown]", final, incrAcked.Load(), incrAcked.Load(), incrUnknown.Load())
	}
	t.Logf("RESULT: %d acknowledged SETs present on all 3 nodes after 4 leader SIGKILLs; counter=%d (acknowledged %d, unknown %d)",
		len(ackedKeys), final, incrAcked.Load(), incrUnknown.Load())
}

func TestMinorityCannotAcknowledgeAndClusterRecovers(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns processes")
	}
	c := newCluster(t, false)
	c.waitLeader(20 * time.Second)
	if o, _ := c.do(5*time.Second, "SET", "before", "1"); o != acked {
		t.Fatal("setup write failed")
	}
	c.kill(c.nodes[0])
	c.kill(c.nodes[1]) // only node 3 is left: a minority of 3
	for i := 0; i < 3; i++ {
		if o, v := c.do(4*time.Second, "SET", fmt.Sprintf("lonely%d", i), "x"); o == acked {
			t.Fatalf("a single surviving node acknowledged a write: %v", v)
		}
	}
	c.start(c.nodes[0], false) // majority is back
	c.waitLeader(30 * time.Second)
	if o, _ := c.do(10*time.Second, "SET", "after", "1"); o != acked {
		t.Fatal("cluster did not accept writes after a majority returned")
	}
	if o, v := c.do(10*time.Second, "GET", "before"); o != acked || string(v.Str) != "1" {
		t.Fatalf("data written before the outage is gone: %v %v", o, v)
	}
	// writes issued while only a minority was alive must not have been committed
	if o, v := c.do(10*time.Second, "GET", "lonely0"); o == acked && !v.Nil {
		t.Fatalf("a write that was never acknowledged was applied: %v", v)
	}
}
