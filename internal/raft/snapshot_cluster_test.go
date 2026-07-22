package raft

import (
	"fmt"
	"testing"
)

func TestLogIsCompactedAsItGrows(t *testing.T) {
	c := newSnapshottingCluster(t, 3, 5)
	c.start()
	leader := c.waitLeader()

	var want []string
	for i := 0; i < 25; i++ {
		cmd := fmt.Sprintf("cmd-%d", i)
		if _, err := c.propose(leader, cmd); err != nil {
			t.Fatalf("propose %q: %v", cmd, err)
		}
		want = append(want, cmd)
	}
	c.waitApplied(want)

	// Every node should have thrown away most of its log by now.
	c.waitFor("every node to compact its log", func() bool {
		for _, id := range c.ids {
			if c.nodes[id].Status().SnapshotIndex == 0 {
				return false
			}
		}
		return true
	})

	for _, id := range c.ids {
		s := c.nodes[id].Status()
		live := s.LastIndex - s.SnapshotIndex
		if live > 10 {
			t.Errorf("%s still holds %d live entries, expected the log to be compacted", id, live)
		}
		t.Logf("%s: snapshot through %d, %d entries still in the log", id, s.SnapshotIndex, live)
	}
}

// The point of snapshots: a node that was away long enough for the entries it
// needs to be compacted has to be caught up with a snapshot instead.
func TestFallenBehindFollowerGetsASnapshot(t *testing.T) {
	c := newSnapshottingCluster(t, 3, 5)
	c.start()
	leader := c.waitLeader()

	// Take a follower out early, while the log is still short.
	victim := c.others(leader.ID())[0]
	if _, err := c.propose(leader, "before-crash"); err != nil {
		t.Fatalf("propose: %v", err)
	}
	c.waitApplied([]string{"before-crash"})
	c.crash(victim)

	// The two that are left keep going until the entries the absent node would
	// need no longer exist anywhere.
	want := []string{"before-crash"}
	for i := 0; i < 30; i++ {
		cmd := fmt.Sprintf("while-away-%d", i)
		if _, err := c.propose(leader, cmd); err != nil {
			t.Fatalf("propose %q: %v", cmd, err)
		}
		want = append(want, cmd)
	}
	c.waitApplied(want, c.others(victim)...)

	if got := leader.Status().SnapshotIndex; got == 0 {
		t.Fatal("the leader never compacted, so this test proves nothing")
	}

	// Bring it back. It cannot be caught up from the log, so it must receive a
	// snapshot and end up with exactly the same state as everyone else.
	c.restart(victim)
	c.waitApplied(want, victim)

	if got := c.nodes[victim].Status().SnapshotIndex; got == 0 {
		t.Error("the follower caught up without ever installing a snapshot")
	}
}

func TestNodeRestartsFromItsOwnSnapshot(t *testing.T) {
	c := newSnapshottingCluster(t, 3, 5)
	c.start()
	leader := c.waitLeader()

	var want []string
	for i := 0; i < 20; i++ {
		cmd := fmt.Sprintf("v%d", i)
		if _, err := c.propose(leader, cmd); err != nil {
			t.Fatalf("propose %q: %v", cmd, err)
		}
		want = append(want, cmd)
	}
	c.waitApplied(want)

	// Restart a follower that has a snapshot of its own. Its log alone no
	// longer covers the full history, so recovery has to start from there.
	victim := c.others(leader.ID())[0]
	c.crash(victim)
	c.restart(victim)

	c.waitApplied(want, victim)
}

func TestWritesKeepFlowingAfterCompaction(t *testing.T) {
	c := newSnapshottingCluster(t, 3, 5)
	c.start()
	leader := c.waitLeader()

	var want []string
	for i := 0; i < 15; i++ {
		cmd := fmt.Sprintf("first-%d", i)
		if _, err := c.propose(leader, cmd); err != nil {
			t.Fatalf("propose %q: %v", cmd, err)
		}
		want = append(want, cmd)
	}
	c.waitApplied(want)

	// Kill the leader once its log has been compacted, and check the cluster
	// still elects and replicates normally on top of a snapshot.
	c.crash(leader.ID())
	survivors := c.others(leader.ID())
	fresh := c.waitLeader(survivors...)

	for i := 0; i < 5; i++ {
		cmd := fmt.Sprintf("second-%d", i)
		if _, err := c.propose(fresh, cmd); err != nil {
			t.Fatalf("propose %q after failover: %v", cmd, err)
		}
		want = append(want, cmd)
	}
	c.waitApplied(want, survivors...)
}
