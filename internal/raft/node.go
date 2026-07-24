package raft

import (
	"log/slog"
	"math/rand"
	"sync"
	"time"
)

// Node is one member of a Raft cluster.
//
// All mutable state lives behind mu. The rule that keeps this simple: never
// hold mu while sending an RPC. Outbound calls copy what they need, release the
// lock, send, then re-acquire to apply the reply — re-checking the term,
// because anything could have happened in between.
type Node struct {
	id        NodeID
	peers     []NodeID
	cfg       Config
	logger    *slog.Logger
	storage   Storage
	transport Transport
	sm        StateMachine

	// smMu guards access to the state machine — applying, snapshotting and
	// restoring. It is separate from mu so a slow state machine never blocks
	// heartbeats or elections.
	//
	// Lock order, whenever both are needed: smMu first, then mu. Never the
	// other way round.
	smMu sync.Mutex

	mu   sync.Mutex
	role Role

	// Persistent state. These must be on disk before the node acts on them.
	currentTerm Term
	votedFor    NodeID
	rlog        *Log

	// Volatile state, rebuilt after a restart.
	commitIndex Index
	lastApplied Index
	leaderID    NodeID

	// Leader state, reset on every election win.
	nextIndex  map[NodeID]Index
	matchIndex map[NodeID]Index

	// sendingSnapshot marks peers with a snapshot transfer already in flight.
	sendingSnapshot map[NodeID]bool

	electionDeadline time.Time
	heartbeatDue     time.Time

	// lastLeaderContact is when we last heard from a leader we accepted. The
	// pre-vote check uses it to refuse to unseat a leader that is doing fine.
	lastLeaderContact time.Time
	rng               *rand.Rand

	applyNotify chan struct{}

	// pending maps a log index to the client blocked on it, leader-side only.
	pending map[Index]*proposal

	// stopping is set under mu before Stop waits, so no goroutine can be
	// launched after the wait begins.
	stopping bool
	stopOnce sync.Once
	stopped  chan struct{}
	wg       sync.WaitGroup
}

// New builds a node and restores whatever the storage layer kept from the last
// run. It does not start any goroutines; call Start for that.
func New(cfg Config) (*Node, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.StateMachine == nil {
		cfg.StateMachine = discardStateMachine{}
	}
	seed := cfg.Seed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}

	n := &Node{
		id:              cfg.ID,
		peers:           append([]NodeID(nil), cfg.Peers...),
		cfg:             cfg,
		logger:          cfg.Logger.With("node", cfg.ID),
		storage:         cfg.Storage,
		transport:       cfg.Transport,
		sm:              cfg.StateMachine,
		role:            Follower,
		rlog:            newLog(),
		nextIndex:       make(map[NodeID]Index),
		matchIndex:      make(map[NodeID]Index),
		sendingSnapshot: make(map[NodeID]bool),
		rng:             rand.New(rand.NewSource(seed)),
		applyNotify:     make(chan struct{}, 1),
		pending:         make(map[Index]*proposal),
		stopped:         make(chan struct{}),
	}

	hard, entries, err := n.storage.Load()
	if err != nil {
		return nil, err
	}
	n.currentTerm = hard.Term
	n.votedFor = hard.VotedFor

	// A snapshot stands in for every entry it covers, so load it first and let
	// the remaining entries stack on top.
	snap, err := n.storage.LoadSnapshot()
	if err != nil {
		return nil, err
	}
	if snap != nil {
		// Nothing else is running yet, but restoreSnapshot expects smMu held
		// and it costs nothing to honour that here.
		n.smMu.Lock()
		err := n.restoreSnapshot(*snap)
		n.smMu.Unlock()
		if err != nil {
			return nil, err
		}
	}
	n.rlog.append(entries...)

	if len(entries) > 0 {
		n.logger.Info("restored from storage",
			"term", n.currentTerm, "entries", len(entries), "last_index", n.rlog.lastIndex())
	}
	return n, nil
}

// ID reports this node's identity.
func (n *Node) ID() NodeID { return n.id }

// quorum is the number of nodes that must agree, counting this one.
func (n *Node) quorum() int { return (len(n.peers)+1)/2 + 1 }

// Status is a point-in-time view of a node, for dashboards and tests.
type Status struct {
	ID          NodeID
	Role        Role
	Term        Term
	Leader      NodeID
	CommitIndex Index
	LastApplied Index
	LastIndex   Index

	// SnapshotIndex is the last index a snapshot covers, so anything at or
	// below it is no longer in the log.
	SnapshotIndex Index
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:            n.id,
		Role:          n.role,
		Term:          n.currentTerm,
		Leader:        n.leaderID,
		CommitIndex:   n.commitIndex,
		LastApplied:   n.lastApplied,
		LastIndex:     n.rlog.lastIndex(),
		SnapshotIndex: n.rlog.snapshotIndex(),
	}
}

// The three persist helpers below all treat a storage error as fatal.
//
// That is deliberate. Raft's safety argument rests on a node never forgetting
// something it has already acted on — if we tell a leader an entry is stored
// and then lose it, a committed write can vanish. Crashing is the honest
// response: the node restarts, replays what did make it to disk, and catches up
// from the leader. Carrying on would quietly break the guarantee.
//
// Callers must hold mu.

func (n *Node) persist() {
	hs := HardState{Term: n.currentTerm, VotedFor: n.votedFor}
	if err := n.storage.SaveHardState(hs); err != nil {
		n.fatal("could not persist hard state", err)
	}
}

func (n *Node) persistEntries(entries []Entry) {
	if err := n.storage.AppendEntries(entries); err != nil {
		n.fatal("could not persist log entries", err)
	}
}

func (n *Node) persistTruncate(i Index) {
	if err := n.storage.TruncateFrom(i); err != nil {
		n.fatal("could not truncate log", err)
	}
}

func (n *Node) fatal(msg string, err error) {
	n.logger.Error(msg, "err", err)
	panic("raft: " + msg + ": " + err.Error())
}
