package chaos

import (
	"context"
	"math/rand"
	"time"

	"github.com/Sparshg3011/raft-consensus/internal/raft"
)

// runNemesis breaks the cluster on a loop: injure it, hold the damage for a
// while, then heal and let it recover before the next round.
//
// The pause after healing matters. Without it the cluster never gets a chance
// to catch up, and the run degenerates into "nothing ever commits" — which
// proves very little.
func (r *runner) runNemesis(ctx context.Context) {
	rng := rand.New(rand.NewSource(r.cfg.Seed * 7))

	// Let the cluster get some work done before the first blow.
	if !sleepCtx(ctx, 4*r.cfg.ElectionTimeout) {
		return
	}

	for ctx.Err() == nil {
		switch rng.Intn(4) {
		case 0:
			r.isolateLeader(rng)
		case 1:
			r.splitCluster(rng)
		case 2:
			r.crashLeader()
		default:
			r.crashMinority(rng)
		}

		// Hold the damage.
		if !sleepCtx(ctx, r.jitter(rng, 4, 10)) {
			break
		}

		r.heal()

		// Let it recover.
		if !sleepCtx(ctx, r.jitter(rng, 4, 8)) {
			break
		}
	}

	r.heal()
}

// jitter returns a random multiple of the election timeout, between lo and hi.
func (r *runner) jitter(rng *rand.Rand, lo, hi int) time.Duration {
	return time.Duration(lo+rng.Intn(hi-lo+1)) * r.cfg.ElectionTimeout
}

// isolateLeader cuts the leader off on its own. It carries on believing it is
// in charge and will happily accept writes it can never commit, which is the
// single most productive way to catch a broken commit rule.
func (r *runner) isolateLeader(rng *rand.Rand) {
	leaders := r.cluster.leaders()
	if len(leaders) == 0 {
		return
	}
	victim := leaders[rng.Intn(len(leaders))].ID()

	var rest []raft.NodeID
	for _, id := range r.cluster.ids {
		if id != victim {
			rest = append(rest, id)
		}
	}

	r.cluster.net.Partition([]raft.NodeID{victim}, rest)
	r.note("isolated leader %s", victim)
}

// splitCluster cuts the cluster into two random sides. Sometimes one side has a
// majority and keeps working; sometimes neither does and everything stalls.
// Both are worth seeing.
func (r *runner) splitCluster(rng *rand.Rand) {
	shuffled := append([]raft.NodeID(nil), r.cluster.ids...)
	rng.Shuffle(len(shuffled), func(i, j int) {
		shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
	})

	cut := 1 + rng.Intn(len(shuffled)-1)
	left, right := shuffled[:cut], shuffled[cut:]

	r.cluster.net.Partition(left, right)
	r.note("split %v | %v", left, right)
}

// crashLeader kills whoever is leading, which forces an election.
func (r *runner) crashLeader() {
	leaders := r.cluster.leaders()
	if len(leaders) == 0 {
		return
	}
	victim := leaders[0].ID()
	r.cluster.crash(victim)
	r.note("crashed leader %s", victim)
}

// crashMinority kills up to half the cluster, rounded down, so a quorum always
// survives and the cluster is expected to keep serving.
func (r *runner) crashMinority(rng *rand.Rand) {
	live := r.cluster.liveIDs()
	budget := (r.cfg.Nodes - 1) / 2
	if len(live) <= r.cfg.Nodes-budget {
		return // already down to the limit
	}

	count := 1 + rng.Intn(budget)
	rng.Shuffle(len(live), func(i, j int) { live[i], live[j] = live[j], live[i] })

	for i := 0; i < count && i < len(live); i++ {
		r.cluster.crash(live[i])
		r.note("crashed %s", live[i])
	}
}

// heal undoes every injury: connections restored, crashed nodes restarted.
func (r *runner) heal() {
	r.cluster.net.Heal()
	for _, id := range r.cluster.ids {
		if r.cluster.isDown(id) {
			if err := r.cluster.restart(id); err != nil {
				r.note("could not restart %s: %v", id, err)
				continue
			}
			r.note("restarted %s", id)
		}
	}
	r.note("healed")
}

// sleepCtx waits, and reports false if the context ended first.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
