package raft

import (
	"testing"
	"time"
)

// disruptionCost measures how many terms a cluster burns through when one node
// is taken away and brought back. Without pre-vote the returning node campaigns
// with a higher term, forcing a healthy leader to step down for no reason.
func disruptionCost(t *testing.T, preVote bool) Term {
	t.Helper()

	c := newCluster(t, 3)
	c.disablePreVote = !preVote
	for _, id := range c.ids {
		c.spawn(id) // rebuild with the setting applied
	}
	c.start()

	leader := c.waitLeader()
	if _, err := c.propose(leader, "before"); err != nil {
		t.Fatalf("propose: %v", err)
	}
	c.waitApplied([]string{"before"})

	// Take a follower away and keep writing, so it comes back with a stale log
	// and cannot win an election.
	victim := c.others(leader.ID())[0]
	c.crash(victim)

	want := []string{"before"}
	for _, cmd := range []string{"a", "b", "c"} {
		if _, err := c.propose(leader, cmd); err != nil {
			t.Fatalf("propose %q: %v", cmd, err)
		}
		want = append(want, cmd)
	}
	c.waitApplied(want, c.others(victim)...)

	termBefore := leader.Status().Term

	// Bring it back still cut off from the others. It sits there timing out,
	// which is the moment that matters: without pre-vote it bumps its term on
	// every timeout, and arrives back carrying a term nobody else has reached.
	c.net.Partition([]NodeID{victim}, c.others(victim))
	c.restart(victim)
	time.Sleep(6 * testElection)

	c.net.Heal()
	time.Sleep(6 * testElection)

	// It must catch up either way — that is not what is being measured.
	c.waitApplied(want)

	var highest Term
	for _, id := range c.ids {
		if term := c.nodes[id].Status().Term; term > highest {
			highest = term
		}
	}
	t.Logf("pre-vote=%v: term went %d -> %d", preVote, termBefore, highest)
	return highest - termBefore
}

func TestPreVoteStopsRejoinDisruption(t *testing.T) {
	withPreVote := disruptionCost(t, true)
	if withPreVote != 0 {
		t.Errorf("a node rejoining cost %d extra terms; pre-vote should cost none", withPreVote)
	}
}

// The counterpart, so the test above is known to be measuring something rather
// than passing by luck: with pre-vote off, the same sequence really does cost
// the cluster a run of pointless elections.
func TestWithoutPreVoteRejoinDisruptsTheCluster(t *testing.T) {
	if cost := disruptionCost(t, false); cost == 0 {
		t.Error("expected the rejoining node to force at least one extra election")
	}
}

func TestPreVoteRefusesWhenALeaderIsAlive(t *testing.T) {
	n := newTestNode(t, "n2", "n3")
	n.currentTerm = 5
	n.lastLeaderContact = time.Now()

	reply := n.HandleRequestVote(&RequestVoteArgs{
		PreVote: true, Term: 6, CandidateID: "n2",
	})
	if reply.VoteGranted {
		t.Error("granted a straw poll while a leader was still being heard from")
	}
	// Crucially, answering must not have moved anything.
	if n.currentTerm != 5 {
		t.Errorf("term moved to %d answering a straw poll", n.currentTerm)
	}
	if n.votedFor != "" {
		t.Errorf("recorded a vote for %q answering a straw poll", n.votedFor)
	}
}

func TestPreVoteGrantedWhenNoLeaderIsAround(t *testing.T) {
	n := newTestNode(t, "n2", "n3")
	n.currentTerm = 5
	// Nothing heard from a leader, ever.

	reply := n.HandleRequestVote(&RequestVoteArgs{
		PreVote: true, Term: 6, CandidateID: "n2",
	})
	if !reply.VoteGranted {
		t.Error("should be willing to see an election started with no leader around")
	}
	if n.currentTerm != 5 || n.votedFor != "" {
		t.Error("answering a straw poll must not change any state")
	}
}

func TestPreVoteRefusedForAStaleLog(t *testing.T) {
	n := newTestNode(t, "n2", "n3")
	seedLog(n, 1, 1, 2)
	n.currentTerm = 2

	reply := n.HandleRequestVote(&RequestVoteArgs{
		PreVote: true, Term: 3, CandidateID: "n2",
		LastLogIndex: 1, LastLogTerm: 1,
	})
	if reply.VoteGranted {
		t.Error("a candidate that could not win should not be encouraged to try")
	}
}
