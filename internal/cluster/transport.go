package cluster

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/naman/nebuladb/internal/raft"
)

const maxFrame = 64 << 20

// Transport carries Raft messages over TCP: one outgoing connection per peer,
// each fed by a bounded queue. Sending never blocks the Raft node; a full queue
// or a dead peer just drops messages, which Raft tolerates by design.
//
// The Raft port has NO authentication or encryption: bind it to loopback or a
// private network.
type Transport struct {
	self    int
	addrs   map[int]string
	log     *slog.Logger
	handler func(raft.Message)
	ln      net.Listener

	mu    sync.Mutex
	peers map[int]chan []byte
	done  chan struct{}
	once  sync.Once
}

// NewTransport listens on addrs[self] and delivers incoming messages to handler.
func NewTransport(self int, addrs map[int]string, log *slog.Logger, handler func(raft.Message)) (*Transport, error) {
	ln, err := net.Listen("tcp", addrs[self])
	if err != nil {
		return nil, err
	}
	t := &Transport{self: self, addrs: addrs, log: log, handler: handler, ln: ln, peers: map[int]chan []byte{}, done: make(chan struct{})}
	go t.accept()
	return t, nil
}

// Addr is the actual listen address.
func (t *Transport) Addr() string { return t.ln.Addr().String() }

// Close stops the transport.
func (t *Transport) Close() {
	t.once.Do(func() { close(t.done); t.ln.Close() })
}

func (t *Transport) accept() {
	for {
		c, err := t.ln.Accept()
		if err != nil {
			return
		}
		go t.serve(c)
	}
}

func (t *Transport) serve(c net.Conn) {
	defer c.Close()
	go func() { <-t.done; c.Close() }()
	r := bufio.NewReaderSize(c, 64<<10)
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return
		}
		n := binary.LittleEndian.Uint32(hdr[:])
		if n > maxFrame {
			return
		}
		buf := make([]byte, n)
		if _, err := io.ReadFull(r, buf); err != nil {
			return
		}
		var m raft.Message
		if err := json.Unmarshal(buf, &m); err != nil {
			t.log.Warn("raft transport: bad message", "err", err)
			return
		}
		t.handler(m)
	}
}

// Send queues m for delivery (non-blocking, lossy).
func (t *Transport) Send(m raft.Message) {
	addr, ok := t.addrs[m.To]
	if !ok || m.To == t.self {
		return
	}
	b, err := json.Marshal(m)
	if err != nil {
		return
	}
	frame := make([]byte, 4+len(b))
	binary.LittleEndian.PutUint32(frame, uint32(len(b)))
	copy(frame[4:], b)
	t.mu.Lock()
	q, ok := t.peers[m.To]
	if !ok {
		q = make(chan []byte, 2048)
		t.peers[m.To] = q
		go t.pump(addr, q)
	}
	t.mu.Unlock()
	select {
	case q <- frame:
	default: // peer is not keeping up: drop
	}
}

func (t *Transport) pump(addr string, q chan []byte) {
	var c net.Conn
	backoff := 50 * time.Millisecond
	for {
		select {
		case <-t.done:
			if c != nil {
				c.Close()
			}
			return
		case f := <-q:
			for c == nil {
				var err error
				c, err = net.DialTimeout("tcp", addr, time.Second)
				if err != nil {
					c = nil
					select {
					case <-t.done:
						return
					case <-time.After(backoff):
					}
					if backoff < time.Second {
						backoff *= 2
					}
					// drop the backlog while the peer is unreachable: stale Raft messages are useless
					for len(q) > 0 {
						<-q
					}
					f = nil
					break
				}
				backoff = 50 * time.Millisecond
			}
			if c == nil || f == nil {
				continue
			}
			c.SetWriteDeadline(time.Now().Add(2 * time.Second))
			if _, err := c.Write(f); err != nil {
				c.Close()
				c = nil
			}
		}
	}
}
