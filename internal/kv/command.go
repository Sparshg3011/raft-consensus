// Package kv is the replicated key-value store that sits on top of Raft.
//
// It is a deterministic state machine: the same commands applied in the same
// order always produce the same map, on every node, forever. That is the only
// thing Raft asks of it.
package kv

import (
	"encoding/json"
	"fmt"
)

// Op is the kind of operation a command performs.
type Op string

const (
	// OpGet reads a key. Reads go through the log like everything else, which
	// is what makes them linearizable — the value came from a point in time a
	// majority agreed on, not from one node's possibly stale copy.
	OpGet Op = "get"

	OpPut    Op = "put"
	OpDelete Op = "delete"

	// OpCAS writes only if the key currently holds an expected value. It gives
	// clients a way to build atomic read-modify-write on top of the store, and
	// it is the operation the consistency checker leans on hardest.
	OpCAS Op = "cas"
)

// Command is one operation against the store.
//
// It is JSON-encoded on the way into the Raft log. A binary encoding would be
// tighter, but a log you can read with less is worth more while you are still
// debugging a consensus protocol.
type Command struct {
	Op    Op     `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`

	// Expect is the value OpCAS requires the key to hold. An empty Expect means
	// "the key must not exist".
	Expect string `json:"expect,omitempty"`
}

// Result is the outcome of applying a Command.
type Result struct {
	// Value is the value read by a get.
	Value string `json:"value,omitempty"`
	// Found reports whether the key was there, for get and delete.
	Found bool `json:"found"`
	// Swapped reports whether a compare-and-swap took effect.
	Swapped bool `json:"swapped,omitempty"`
	// Err is set when the command itself was malformed.
	Err string `json:"error,omitempty"`
}

func (c Command) Encode() ([]byte, error) {
	return json.Marshal(c)
}

func DecodeCommand(b []byte) (Command, error) {
	var c Command
	if err := json.Unmarshal(b, &c); err != nil {
		return Command{}, fmt.Errorf("kv: bad command: %w", err)
	}
	if c.Key == "" {
		return Command{}, fmt.Errorf("kv: command has no key")
	}
	return c, nil
}
