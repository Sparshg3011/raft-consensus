package raft

// StateMachine is the application that Raft replicates.
//
// Apply is called once per committed entry, in log order, from a single
// goroutine — so implementations do not need their own locking for it. Raft
// never looks inside a command; encoding is entirely the application's business.
//
// The contract that makes replication meaningful: applying the same sequence of
// commands to two copies must leave them in the same state. No clocks, no
// randomness, no reading the outside world.
type StateMachine interface {
	Apply(cmd []byte) any
}

// discardStateMachine accepts everything and remembers nothing. It lets the
// consensus layer be exercised on its own.
type discardStateMachine struct{}

func (discardStateMachine) Apply([]byte) any { return nil }
