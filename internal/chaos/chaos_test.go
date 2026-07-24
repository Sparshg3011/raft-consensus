package chaos

import (
	"context"
	"testing"
	"time"

	"github.com/Sparshg3011/raft-consensus/internal/linz"
)

// report prints what a run did, so a failure comes with the evidence attached.
func report(t *testing.T, res *Result) {
	t.Helper()
	t.Log(res)
	for _, e := range res.Events {
		t.Log("  ", e)
	}
}

// runChaos executes one run and asserts the three things that must hold no
// matter what was thrown at the cluster.
func runChaos(t *testing.T, cfg Config) *Result {
	t.Helper()

	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	report(t, res)

	if res.OK == 0 {
		t.Fatal("no operation ever succeeded, so this run proves nothing")
	}

	// 1. Every client's view has to fit some single sequential history.
	if err := linz.Check(res.History); err != nil {
		t.Errorf("history is not linearizable: %v", err)
	}
	// 2. Once the failures stop, every node must agree.
	if !res.Converged {
		t.Errorf("nodes did not converge: %s", res.Divergence)
	}
	return res
}

// The baseline. If this ever fails, the problem is the harness, not the chaos.
func TestNoFailuresIsLinearizable(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Nemesis = false
	cfg.Duration = 3 * time.Second

	res := runChaos(t, cfg)
	if res.Unknown != 0 {
		t.Errorf("%d operations had an unknown outcome with nothing going wrong", res.Unknown)
	}
}

// The real test: keep the cluster under a steady rain of partitions and crashes
// and check that clients still cannot observe anything impossible.
func TestChaosIsLinearizable(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos runs take several seconds")
	}

	res := runChaos(t, DefaultConfig())

	if len(res.Events) == 0 {
		t.Error("the nemesis never fired, so nothing was actually tested")
	}
	if res.LeaderTerms < 2 {
		t.Errorf("term never advanced past %d — no leader ever actually failed over", res.LeaderTerms)
	}
}

// Same again with different seeds. Failure interleavings are what find the
// remaining bugs, and one seed only ever explores one of them.
func TestChaosAcrossSeeds(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos runs take several seconds")
	}

	for _, seed := range []int64{2, 3, 4} {
		seed := seed
		t.Run(seedName(seed), func(t *testing.T) {
			t.Parallel()
			cfg := DefaultConfig()
			cfg.Seed = seed
			cfg.Duration = 6 * time.Second
			runChaos(t, cfg)
		})
	}
}

// A three-node cluster has no slack: one node down and every write needs both
// survivors. Worth its own run.
func TestChaosOnThreeNodes(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos runs take several seconds")
	}

	cfg := DefaultConfig()
	cfg.Nodes = 3
	cfg.Clients = 4
	cfg.Duration = 6 * time.Second
	runChaos(t, cfg)
}

// Snapshotting aggressively means followers keep falling off the back of the
// log and being caught up by snapshot install, under failure.
func TestChaosWithFrequentSnapshots(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos runs take several seconds")
	}

	cfg := DefaultConfig()
	cfg.SnapshotThreshold = 5
	cfg.Duration = 6 * time.Second
	runChaos(t, cfg)
}

func seedName(seed int64) string {
	return "seed-" + string(rune('0'+seed))
}
