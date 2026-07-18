package raft

import (
	"testing"
	"time"
)

func TestClusterElectsOneLeader(t *testing.T) {
	c := newCluster(t, 3)
	c.start()

	leader := c.waitLeader()
	t.Logf("elected %s in term %d", leader.ID(), leader.Status().Term)

	// Everyone should agree on the term and on who is in charge.
	want := leader.Status().Term
	c.waitFor("followers to accept the leader", func() bool {
		for _, id := range c.others(leader.ID()) {
			s := c.nodes[id].Status()
			if s.Role != Follower || s.Term != want || s.Leader != leader.ID() {
				return false
			}
		}
		return true
	})
}

func TestLeaderStaysLeaderWhileHealthy(t *testing.T) {
	c := newCluster(t, 3)
	c.start()

	leader := c.waitLeader()
	term := leader.Status().Term

	// Heartbeats should hold off elections indefinitely. Ten election timeouts
	// is far longer than a follower would tolerate silence.
	time.Sleep(10 * testElection)

	s := leader.Status()
	if s.Role != Leader {
		t.Fatalf("%s gave up leadership on its own: role %v", leader.ID(), s.Role)
	}
	if s.Term != term {
		t.Errorf("term drifted from %d to %d with no failure", term, s.Term)
	}
}

func TestNewLeaderAfterCrash(t *testing.T) {
	c := newCluster(t, 5)
	c.start()

	old := c.waitLeader()
	oldTerm := old.Status().Term
	c.crash(old.ID())

	survivors := c.others(old.ID())
	fresh := c.waitLeader(survivors...)

	if fresh.ID() == old.ID() {
		t.Fatal("the crashed node cannot still be leading")
	}
	if got := fresh.Status().Term; got <= oldTerm {
		t.Errorf("new term %d should be past the old one %d", got, oldTerm)
	}
	t.Logf("%s took over from %s in term %d", fresh.ID(), old.ID(), fresh.Status().Term)
}

func TestMinorityCannotElectLeader(t *testing.T) {
	c := newCluster(t, 3)
	// Cut n1 off before anything starts, so nobody has won an election yet.
	c.net.partition([]NodeID{"n1"}, []NodeID{"n2", "n3"})
	c.start()

	// The side with a majority still works.
	c.waitLeader("n2", "n3")

	// The lone node keeps campaigning and keeps losing.
	time.Sleep(5 * testElection)
	if s := c.nodes["n1"].Status(); s.Role == Leader {
		t.Fatalf("n1 elected itself with no quorum (term %d)", s.Term)
	}
}

func TestPartitionedNodeRejoinsAndCatchesUp(t *testing.T) {
	c := newCluster(t, 3)
	c.net.partition([]NodeID{"n1"}, []NodeID{"n2", "n3"})
	c.start()

	leader := c.waitLeader("n2", "n3")
	c.net.heal()

	// Once it can hear the leader again, the isolated node settles down as a
	// follower on the leader's term.
	c.waitFor("n1 to rejoin as a follower", func() bool {
		s := c.nodes["n1"].Status()
		return s.Role == Follower && s.Leader == leader.ID()
	})
}
