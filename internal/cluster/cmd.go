// Package cluster turns a set of NebulaDB nodes into one fault-tolerant database
// using the Raft implementation in internal/raft.
//
// Model: a REPLICATED STATE MACHINE. Every write command is encoded into a Raft
// log entry; once a majority has stored the entry and it is committed, EVERY node
// evaluates the same command against its own engine, in log order, on one
// goroutine. Evaluation is deterministic: it reads only the node's own state and
// the clock value carried by the entry (never the wall clock), so all nodes
// compute the same final puts and deletes. The node that proposed the command
// returns the evaluation result to the client.
package cluster

import (
	"encoding/binary"
	"fmt"
)

// Command opcodes.
const (
	opTime    byte = 1 // advances the replicated clock; changes no data
	opSet     byte = 2 // key, value, expireAt(8), flags(1)
	opMSet    byte = 3 // k1, v1, k2, v2, ...
	opDel     byte = 4 // k1, k2, ...
	opIncr    byte = 5 // key, delta(8)
	opExpire  byte = 6 // key, at(8)
	opPersist byte = 7 // key
	opFlush   byte = 8 // (none)
)

// Set flags.
const (
	flagNX      byte = 1
	flagXX      byte = 2
	flagKeepTTL byte = 4
)

// encodeCmd: op u8 | now i64 | argc u32 | argc x (len u32 | bytes)
func encodeCmd(op byte, nowMs int64, args ...[]byte) []byte {
	n := 13
	for _, a := range args {
		n += 4 + len(a)
	}
	b := make([]byte, 0, n)
	b = append(b, op)
	b = binary.LittleEndian.AppendUint64(b, uint64(nowMs))
	b = binary.LittleEndian.AppendUint32(b, uint32(len(args)))
	for _, a := range args {
		b = binary.LittleEndian.AppendUint32(b, uint32(len(a)))
		b = append(b, a...)
	}
	return b
}

func decodeCmd(b []byte) (op byte, nowMs int64, args [][]byte, err error) {
	if len(b) < 13 {
		return 0, 0, nil, fmt.Errorf("cluster: short command")
	}
	op = b[0]
	nowMs = int64(binary.LittleEndian.Uint64(b[1:]))
	argc := int(binary.LittleEndian.Uint32(b[9:]))
	b = b[13:]
	for i := 0; i < argc; i++ {
		if len(b) < 4 {
			return 0, 0, nil, fmt.Errorf("cluster: truncated command")
		}
		l := int(binary.LittleEndian.Uint32(b))
		b = b[4:]
		if l < 0 || len(b) < l {
			return 0, 0, nil, fmt.Errorf("cluster: truncated argument")
		}
		args = append(args, b[:l])
		b = b[l:]
	}
	return op, nowMs, args, nil
}

func i64(v int64) []byte { return binary.LittleEndian.AppendUint64(nil, uint64(v)) }

func toI64(b []byte) int64 {
	if len(b) != 8 {
		return 0
	}
	return int64(binary.LittleEndian.Uint64(b))
}
