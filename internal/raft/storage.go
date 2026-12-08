package raft

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
)

// MemStorage keeps everything in memory. Tests use it; "restarting" a node means
// building a new Node over the same MemStorage.
type MemStorage struct {
	mu       sync.Mutex
	term     uint64
	votedFor int
	log      []Entry
}

// LoadState implements Storage.
func (s *MemStorage) LoadState() (uint64, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.term, s.votedFor, nil
}

// SaveState implements Storage.
func (s *MemStorage) SaveState(t uint64, v int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.term, s.votedFor = t, v
	return nil
}

// LoadLog implements Storage.
func (s *MemStorage) LoadLog() ([]Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Entry(nil), s.log...), nil
}

// Append implements Storage.
func (s *MemStorage) Append(es []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.log = append(s.log, es...)
	return nil
}

// TruncateFrom implements Storage.
func (s *MemStorage) TruncateFrom(i uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i >= 1 && int(i-1) < len(s.log) {
		s.log = s.log[:i-1]
	}
	return nil
}

// FileStorage persists Raft state in a directory:
//
//	state   JSON {term, voted_for}, replaced atomically (tmp + fsync + rename + dir fsync)
//	log     append-only records: len u32 | crc32c u32 | term u64 | index u64 | data
//
// A record cut short by a crash (bad length or checksum) ends the log: it was never
// acknowledged to anyone because every append is fsynced before Raft sends the
// message that depends on it.
type FileStorage struct {
	dir     string
	f       *os.File
	offsets []int64 // offsets[i] = file offset of the record for index i+1
	size    int64
}

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// OpenFileStorage opens (creating) dir.
func OpenFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, "log"), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	s := &FileStorage{dir: dir, f: f}
	if _, err := s.scan(); err != nil {
		f.Close()
		return nil, err
	}
	syncDir(dir)
	return s, nil
}

// Close closes the log file.
func (s *FileStorage) Close() error { return s.f.Close() }

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
}

// scan reads the log, truncating a torn tail, and returns the entries.
func (s *FileStorage) scan() ([]Entry, error) {
	data, err := os.ReadFile(filepath.Join(s.dir, "log"))
	if err != nil {
		return nil, err
	}
	var es []Entry
	s.offsets = s.offsets[:0]
	off := 0
	for off+8 <= len(data) {
		n := int(binary.LittleEndian.Uint32(data[off:]))
		sum := binary.LittleEndian.Uint32(data[off+4:])
		if n < 16 || off+8+n > len(data) || crc32.Checksum(data[off+8:off+8+n], crcTable) != sum {
			break
		}
		p := data[off+8 : off+8+n]
		e := Entry{Term: binary.LittleEndian.Uint64(p), Index: binary.LittleEndian.Uint64(p[8:]), Data: append([]byte(nil), p[16:]...)}
		if e.Index != uint64(len(es)+1) {
			return nil, fmt.Errorf("raft log: entry %d at position %d", e.Index, len(es)+1)
		}
		s.offsets = append(s.offsets, int64(off))
		es = append(es, e)
		off += 8 + n
	}
	if off != len(data) { // torn tail
		if err := s.f.Truncate(int64(off)); err != nil {
			return nil, err
		}
		if err := s.f.Sync(); err != nil {
			return nil, err
		}
	}
	s.size = int64(off)
	return es, nil
}

// LoadLog implements Storage.
func (s *FileStorage) LoadLog() ([]Entry, error) { return s.scan() }

// Append implements Storage.
func (s *FileStorage) Append(es []Entry) error {
	var buf []byte
	off := s.size
	var offs []int64
	for _, e := range es {
		offs = append(offs, off+int64(len(buf)))
		p := make([]byte, 16+len(e.Data))
		binary.LittleEndian.PutUint64(p, e.Term)
		binary.LittleEndian.PutUint64(p[8:], e.Index)
		copy(p[16:], e.Data)
		var h [8]byte
		binary.LittleEndian.PutUint32(h[:], uint32(len(p)))
		binary.LittleEndian.PutUint32(h[4:], crc32.Checksum(p, crcTable))
		buf = append(buf, h[:]...)
		buf = append(buf, p...)
	}
	if _, err := s.f.WriteAt(buf, off); err != nil {
		_ = s.f.Truncate(off) // do not leave a partial record behind a success
		return err
	}
	if err := s.f.Sync(); err != nil {
		return err // fsync failure: the caller halts the node (never retry a failed fsync)
	}
	s.offsets = append(s.offsets, offs...)
	s.size = off + int64(len(buf))
	return nil
}

// TruncateFrom implements Storage.
func (s *FileStorage) TruncateFrom(index uint64) error {
	if index < 1 || int(index-1) >= len(s.offsets) {
		return nil
	}
	off := s.offsets[index-1]
	if err := s.f.Truncate(off); err != nil {
		return err
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	s.offsets = s.offsets[:index-1]
	s.size = off
	return nil
}

type stateFile struct {
	Term     uint64 `json:"term"`
	VotedFor int    `json:"voted_for"`
}

// LoadState implements Storage.
func (s *FileStorage) LoadState() (uint64, int, error) {
	b, err := os.ReadFile(filepath.Join(s.dir, "state"))
	if errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, err
	}
	var st stateFile
	if err := json.Unmarshal(b, &st); err != nil {
		return 0, 0, fmt.Errorf("raft state file corrupt: %w", err)
	}
	return st.Term, st.VotedFor, nil
}

// SaveState implements Storage.
func (s *FileStorage) SaveState(term uint64, votedFor int) error {
	b, _ := json.Marshal(stateFile{term, votedFor})
	path := filepath.Join(s.dir, "state")
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	syncDir(s.dir)
	return nil
}
