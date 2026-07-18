package raft

// HandleAppendEntries is the follower side of replication. It is also the
// heartbeat: a request with no entries still proves a leader is alive.
//
// The consistency check is the heart of it. The leader names the entry it
// believes comes immediately before the ones it is sending; if we don't have
// that exact entry, our logs have diverged and we reject. That single rule is
// what makes the Log Matching Property hold — if two logs agree on an entry,
// they agree on everything before it.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	// A leader from an old term has been deposed and doesn't know it yet.
	if args.Term < n.currentTerm {
		return &AppendEntriesReply{Term: n.currentTerm}
	}

	// Anything at our term or newer means there is a live leader, so a
	// candidate gives up and everyone holds off on starting an election.
	n.becomeFollower(args.Term, args.LeaderID)
	n.resetElectionTimer()

	reply := &AppendEntriesReply{Term: n.currentTerm}
	if !n.checkPrevEntry(args, reply) {
		return reply
	}

	n.mergeEntries(args.Entries)

	// The leader's commit index is authoritative, but we can only apply as far
	// as our own log actually reaches.
	if args.LeaderCommit > n.commitIndex {
		n.commitIndex = min(args.LeaderCommit, n.rlog.lastIndex())
	}

	reply.Success = true
	return reply
}

// checkPrevEntry verifies we hold the entry the leader named. On a mismatch it
// fills in the conflict hint so the leader can skip an entire term in one round
// trip instead of backing up one index at a time.
//
// Caller must hold mu.
func (n *Node) checkPrevEntry(args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	// Our log is too short. Point the leader straight at our end.
	if args.PrevLogIndex > n.rlog.lastIndex() {
		reply.ConflictIndex = n.rlog.lastIndex() + 1
		return false
	}

	// The leader is behind our snapshot. Everything up to there is committed,
	// so it cannot conflict — just ask for what comes after.
	if args.PrevLogIndex < n.rlog.snapshotIndex() {
		reply.ConflictIndex = n.rlog.snapshotIndex() + 1
		return false
	}

	term, ok := n.rlog.term(args.PrevLogIndex)
	if !ok || term != args.PrevLogTerm {
		reply.ConflictTerm = term
		reply.ConflictIndex = n.firstIndexOfTerm(args.PrevLogIndex, term)
		return false
	}
	return true
}

// mergeEntries writes the leader's entries into our log.
//
// It deliberately does not truncate up front. A delayed or duplicated request
// can carry entries we already have plus older ones; blindly cutting the log at
// PrevLogIndex would throw away good entries that a later request had already
// delivered. Instead we skip the matching prefix and only truncate at the first
// real disagreement.
//
// Caller must hold mu.
func (n *Node) mergeEntries(entries []Entry) {
	for i, e := range entries {
		existing, ok := n.rlog.at(e.Index)
		if ok && existing.Term == e.Term {
			continue // already have this one
		}
		if ok {
			// Same index, different term: this entry and everything after it
			// belongs to a leader that lost. Drop it.
			n.rlog.truncateFrom(e.Index)
			n.persistTruncate(e.Index)
		}
		rest := entries[i:]
		n.rlog.append(rest...)
		n.persistEntries(rest)
		return
	}
}

// firstIndexOfTerm walks back from a conflicting index to the start of that
// term's run, so the leader can retry from before the whole bad stretch.
//
// Caller must hold mu.
func (n *Node) firstIndexOfTerm(from Index, term Term) Index {
	i := from
	for i > n.rlog.firstIndex() {
		t, ok := n.rlog.term(i - 1)
		if !ok || t != term {
			break
		}
		i--
	}
	return i
}
