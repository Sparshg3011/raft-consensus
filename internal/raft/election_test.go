package raft

import "testing"

func TestVoteGrantedWhenBothLogsEmpty(t *testing.T) {
	n := newTestNode(t, "n2", "n3")

	reply := n.HandleRequestVote(&RequestVoteArgs{Term: 1, CandidateID: "n2"})
	if !reply.VoteGranted {
		t.Fatal("expected the vote to be granted")
	}
	if reply.Term != 1 {
		t.Errorf("reply term = %d, want 1", reply.Term)
	}
	if n.votedFor != "n2" {
		t.Errorf("votedFor = %q, want n2", n.votedFor)
	}
}

func TestVoteDeniedForStaleTerm(t *testing.T) {
	n := newTestNode(t, "n2", "n3")
	n.currentTerm = 5

	reply := n.HandleRequestVote(&RequestVoteArgs{Term: 3, CandidateID: "n2"})
	if reply.VoteGranted {
		t.Error("voted for a candidate from an older term")
	}
	if reply.Term != 5 {
		t.Errorf("reply term = %d, want 5 so the candidate steps down", reply.Term)
	}
}

func TestOnlyOneVotePerTerm(t *testing.T) {
	n := newTestNode(t, "n2", "n3")

	if !n.HandleRequestVote(&RequestVoteArgs{Term: 1, CandidateID: "n2"}).VoteGranted {
		t.Fatal("first vote should be granted")
	}
	if n.HandleRequestVote(&RequestVoteArgs{Term: 1, CandidateID: "n3"}).VoteGranted {
		t.Error("voted twice in the same term")
	}

	// A new term is a clean slate.
	if !n.HandleRequestVote(&RequestVoteArgs{Term: 2, CandidateID: "n3"}).VoteGranted {
		t.Error("should vote again in a later term")
	}
}

func TestRepeatedRequestGetsTheSameAnswer(t *testing.T) {
	n := newTestNode(t, "n2", "n3")
	args := &RequestVoteArgs{Term: 1, CandidateID: "n2"}

	// A candidate re-sending after a dropped reply must not be turned away.
	if !n.HandleRequestVote(args).VoteGranted || !n.HandleRequestVote(args).VoteGranted {
		t.Error("re-asking the same candidate should return the same vote")
	}
}

func TestVoteDeniedWhenCandidateLogIsBehind(t *testing.T) {
	n := newTestNode(t, "n2", "n3")
	seedLog(n, 1, 1, 2) // our log ends at index 3, term 2

	cases := []struct {
		name      string
		lastIndex Index
		lastTerm  Term
		want      bool
	}{
		{"older final term", 5, 1, false},
		{"same term but shorter", 2, 2, false},
		{"same term same length", 3, 2, true},
		{"same term but longer", 4, 2, true},
		{"newer term even if shorter", 1, 3, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			n.currentTerm, n.votedFor = 2, "" // reset between subtests
			args := &RequestVoteArgs{
				Term: 3, CandidateID: "n2",
				LastLogIndex: c.lastIndex, LastLogTerm: c.lastTerm,
			}
			if got := n.HandleRequestVote(args).VoteGranted; got != c.want {
				t.Errorf("granted = %v, want %v", got, c.want)
			}
		})
	}
}

func TestHigherTermMakesLeaderStepDown(t *testing.T) {
	n := newTestNode(t, "n2", "n3")
	n.currentTerm = 2
	n.becomeLeader()

	n.HandleRequestVote(&RequestVoteArgs{Term: 7, CandidateID: "n2"})

	if n.role != Follower {
		t.Errorf("role = %v, want follower", n.role)
	}
	if n.currentTerm != 7 {
		t.Errorf("term = %d, want 7", n.currentTerm)
	}
}
