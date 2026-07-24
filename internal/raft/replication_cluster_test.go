package raft

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

func TestWritesReachEveryNode(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	leader := c.waitLeader()

	want := []string{"alpha", "beta", "gamma"}
	for _, cmd := range want {
		if _, err := c.propose(leader, cmd); err != nil {
			t.Fatalf("propose %q: %v", cmd, err)
		}
	}

	c.waitApplied(want)
}

func TestFollowersRejectWrites(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	leader := c.waitLeader()

	for _, id := range c.others(leader.ID()) {
		_, err := c.propose(c.nodes[id], "nope")
		if !errors.Is(err, ErrNotLeader) {
			t.Errorf("propose to follower %s: err = %v, want ErrNotLeader", id, err)
		}
		// The follower should point the client at the real leader.
		var notLeader NotLeaderError
		if errors.As(err, &notLeader) && notLeader.Leader != leader.ID() {
			t.Errorf("%s redirected to %q, want %q", id, notLeader.Leader, leader.ID())
		}
	}
}

func TestCommittedWritesSurviveLeaderCrash(t *testing.T) {
	c := newCluster(t, 5)
	c.start()

	old := c.waitLeader()
	want := []string{"a", "b", "c"}
	for _, cmd := range want {
		if _, err := c.propose(old, cmd); err != nil {
			t.Fatalf("propose %q: %v", cmd, err)
		}
	}
	c.waitApplied(want)

	// Take out the leader. Everything already committed must still be there.
	c.crash(old.ID())
	survivors := c.others(old.ID())
	fresh := c.waitLeader(survivors...)

	c.waitApplied(want, survivors...)

	// And the cluster must keep accepting new writes.
	if _, err := c.propose(fresh, "d"); err != nil {
		t.Fatalf("propose after failover: %v", err)
	}
	c.waitApplied(append(want, "d"), survivors...)
}

func TestRestartedNodeRebuildsFromItsLog(t *testing.T) {
	c := newCluster(t, 3)
	c.start()
	leader := c.waitLeader()

	want := []string{"one", "two"}
	for _, cmd := range want {
		if _, err := c.propose(leader, cmd); err != nil {
			t.Fatalf("propose %q: %v", cmd, err)
		}
	}
	c.waitApplied(want)

	// Restart a follower. Its state machine comes back empty and has to be
	// rebuilt by replaying the log it kept on disk.
	victim := c.others(leader.ID())[0]
	before := c.machines[victim]

	c.crash(victim)
	c.restart(victim)

	if c.machines[victim] == before {
		t.Fatal("restart should have given the node a fresh, empty state machine")
	}
	c.waitApplied(want, victim)
}

// A minority partition cannot commit anything. When it heals, whatever the
// isolated leader accepted must be rolled back, and the writes the majority
// made must be on every node.
func TestMinorityWritesAreRolledBack(t *testing.T) {
	c := newCluster(t, 5)
	c.start()

	old := c.waitLeader()
	if _, err := c.propose(old, "committed-before"); err != nil {
		t.Fatalf("propose: %v", err)
	}
	c.waitApplied([]string{"committed-before"})

	// Strand the old leader with one follower: two nodes out of five.
	majority := c.others(old.ID())
	minority := []NodeID{old.ID(), majority[0]}
	majority = majority[1:]
	c.net.Partition(minority, majority)

	// The old leader still thinks it is in charge, and will accept the write —
	// but it can never reach a quorum, so the client gets an error.
	if _, err := c.propose(old, "stranded"); err == nil {
		t.Fatal("a write with no quorum must not report success")
	}

	// The majority elects someone else and carries on.
	fresh := c.waitLeader(majority...)
	for _, cmd := range []string{"after-1", "after-2"} {
		if _, err := c.propose(fresh, cmd); err != nil {
			t.Fatalf("propose %q on the majority side: %v", cmd, err)
		}
	}

	c.net.Heal()

	// Everyone converges on the majority's history, and the stranded write is
	// nowhere to be found.
	want := []string{"committed-before", "after-1", "after-2"}
	c.waitApplied(want)
	for _, id := range c.ids {
		if slices.Contains(c.appliedOn(id), "stranded") {
			t.Errorf("%s applied a write that never reached a quorum", id)
		}
	}
}

func TestLogsConvergeUnderRepeatedFailures(t *testing.T) {
	c := newCluster(t, 5)
	c.start()

	var want []string
	for round := 0; round < 3; round++ {
		leader := c.waitLeader()

		for i := 0; i < 3; i++ {
			cmd := fmt.Sprintf("r%d-%d", round, i)
			if _, err := c.propose(leader, cmd); err != nil {
				t.Fatalf("round %d propose %q: %v", round, cmd, err)
			}
			want = append(want, cmd)
		}

		// Knock the leader out, then bring it straight back. It rejoins with a
		// stale log and has to be caught up by whoever replaced it.
		c.crash(leader.ID())
		c.restart(leader.ID())
	}

	c.waitApplied(want)
}
