package chaos

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"time"

	"github.com/Sparshg3011/raft-consensus/internal/kv"
	"github.com/Sparshg3011/raft-consensus/internal/linz"
	"github.com/Sparshg3011/raft-consensus/internal/raft"
)

// Config describes one chaos run.
type Config struct {
	Nodes   int
	Clients int

	// Keys is the size of the key space. More keys means shorter per-key
	// histories, which the linearizability checker is much happier about.
	Keys     int
	Duration time.Duration

	// Seed makes a run reproducible: same seed, same failures, same order.
	Seed int64

	// Nemesis turns failure injection on. With it off this is just a load test,
	// which is useful for telling a real bug apart from a flaky harness.
	Nemesis bool

	Heartbeat         time.Duration
	ElectionTimeout   time.Duration
	SnapshotThreshold int

	// RequestTimeout is how long a client waits before giving up. Anything that
	// times out is recorded as an unknown outcome, not a failure.
	RequestTimeout time.Duration

	Logger *slog.Logger
}

// DefaultConfig is a run that finishes in a few seconds and still breaks things
// often enough to be interesting.
func DefaultConfig() Config {
	return Config{
		Nodes:             5,
		Clients:           8,
		Keys:              12,
		Duration:          10 * time.Second,
		Seed:              1,
		Nemesis:           true,
		Heartbeat:         20 * time.Millisecond,
		ElectionTimeout:   120 * time.Millisecond,
		SnapshotThreshold: 40,
		RequestTimeout:    2 * time.Second,
		Logger:            discardLogger(),
	}
}

// Result is everything a run produced.
type Result struct {
	History linz.History

	// Counts of what clients saw. Rejected requests are not in the history at
	// all: the cluster refused them outright, so they never happened.
	OK       int
	Unknown  int
	Rejected int

	// Events is the nemesis's log, so a failure can be reproduced by hand.
	Events []string

	// Converged reports whether every surviving node ended up with the same
	// applied state once the failures stopped.
	Converged   bool
	Divergence  string
	LeaderTerms int
}

func (r Result) String() string {
	return fmt.Sprintf(
		"%d operations (%d acknowledged, %d unknown, %d rejected), %d failures injected, %d terms",
		r.OK+r.Unknown, r.OK, r.Unknown, r.Rejected, len(r.Events), r.LeaderTerms)
}

// Run starts a cluster, drives it, breaks it, and returns what happened.
func Run(ctx context.Context, cfg Config) (*Result, error) {
	if cfg.Logger == nil {
		cfg.Logger = discardLogger()
	}
	if cfg.Nodes < 3 || cfg.Nodes%2 == 0 {
		return nil, errors.New("chaos: use an odd number of nodes, at least 3")
	}

	c, err := newCluster(cfg)
	if err != nil {
		return nil, err
	}
	c.start()
	defer c.stop()

	if !c.waitForLeader(5 * time.Second) {
		return nil, errors.New("chaos: no leader was ever elected")
	}

	r := &runner{cluster: c, cfg: cfg, start: time.Now()}

	runCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()

	var wg sync.WaitGroup
	for i := 0; i < cfg.Clients; i++ {
		wg.Add(1)
		go func(client int) {
			defer wg.Done()
			r.runClient(runCtx, client)
		}(i)
	}

	var nemesis sync.WaitGroup
	if cfg.Nemesis {
		nemesis.Add(1)
		go func() {
			defer nemesis.Done()
			r.runNemesis(runCtx)
		}()
	}

	wg.Wait()
	nemesis.Wait()

	// Put everything back and give the cluster a chance to settle, so the
	// convergence check is about correctness rather than timing.
	c.net.Heal()
	for _, id := range c.ids {
		if err := c.restart(id); err != nil {
			return nil, err
		}
	}
	r.settle()

	converged, why := c.converged()

	return &Result{
		History:     r.history(),
		OK:          r.ok,
		Unknown:     r.unknown,
		Rejected:    r.rejected,
		Events:      r.events,
		Converged:   converged,
		Divergence:  why,
		LeaderTerms: int(r.highestTerm()),
	}, nil
}

type runner struct {
	cluster *cluster
	cfg     Config
	start   time.Time

	mu     sync.Mutex
	ops    linz.History
	events []string

	ok       int
	unknown  int
	rejected int
}

// now is a monotonic timestamp. The checker compares these to decide which
// operations overlap, so it must never go backwards.
func (r *runner) now() int64 { return int64(time.Since(r.start)) }

func (r *runner) history() linz.History {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append(linz.History(nil), r.ops...)
}

func (r *runner) record(op linz.Op) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ops = append(r.ops, op)
	switch op.Outcome {
	case linz.OK:
		r.ok++
	case linz.Unknown:
		r.unknown++
	}
}

func (r *runner) note(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, fmt.Sprintf("%8s  %s",
		time.Duration(r.now()).Round(time.Millisecond), fmt.Sprintf(format, args...)))
}

func (r *runner) countRejected() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.rejected++
}

func (r *runner) highestTerm() raft.Term {
	var highest raft.Term
	for _, id := range r.cluster.ids {
		if node := r.cluster.node(id); node != nil {
			if t := node.Status().Term; t > highest {
				highest = t
			}
		}
	}
	return highest
}

// settle waits for the cluster to go quiet after the failures stop.
func (r *runner) settle() {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if ok, _ := r.cluster.converged(); ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// values is a small pool, so compare-and-swap operations actually hit their
// expectation often enough to be worth recording.
var values = []string{"alpha", "beta", "gamma", "delta"}

func (r *runner) runClient(ctx context.Context, client int) {
	rng := rand.New(rand.NewSource(r.cfg.Seed*1000 + int64(client)))

	for ctx.Err() == nil {
		key := fmt.Sprintf("key-%d", rng.Intn(r.cfg.Keys))
		r.invoke(ctx, client, key, rng)

		// A short random pause keeps clients from marching in lockstep.
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(rng.Intn(8)) * time.Millisecond):
		}
	}
}

// invoke performs one operation and records what the client observed.
func (r *runner) invoke(ctx context.Context, client int, key string, rng *rand.Rand) {
	op := linz.Op{Client: client, Key: key}
	cmd := kv.Command{Key: key}

	switch n := rng.Intn(10); {
	case n < 4:
		op.Kind, cmd.Op = linz.Put, kv.OpPut
		op.Value = values[rng.Intn(len(values))]
		cmd.Value = op.Value
	case n < 8:
		op.Kind, cmd.Op = linz.Get, kv.OpGet
	case n < 9:
		op.Kind, cmd.Op = linz.Delete, kv.OpDelete
	default:
		op.Kind, cmd.Op = linz.CAS, kv.OpCAS
		op.Expect = values[rng.Intn(len(values))]
		op.Value = values[rng.Intn(len(values))]
		cmd.Expect, cmd.Value = op.Expect, op.Value
	}

	// Pick among the nodes that believe they are leading. During a partition
	// that may well be a leader nobody else is listening to any more, which is
	// the case worth exercising.
	leaders := r.cluster.leaders()
	if len(leaders) == 0 {
		time.Sleep(5 * time.Millisecond)
		return
	}
	node := leaders[rng.Intn(len(leaders))]

	raw, err := cmd.Encode()
	if err != nil {
		return
	}

	callCtx, cancel := context.WithTimeout(ctx, r.cfg.RequestTimeout)
	defer cancel()

	op.Invoked = r.now()
	out, err := node.Propose(callCtx, raw)
	op.Returned = r.now()

	switch {
	case err == nil:
		res, ok := out.(kv.Result)
		if !ok {
			return
		}
		op.Outcome = linz.OK
		op.GotValue, op.GotFound, op.Swapped = res.Value, res.Found, res.Swapped

	case errors.Is(err, raft.ErrNotLeader):
		// Refused before it entered any log, so it definitively did not happen
		// and does not belong in the history.
		r.countRejected()
		return

	default:
		// Timed out, lost leadership, node shut down. The command may have been
		// replicated and committed anyway — the client simply cannot tell.
		op.Outcome = linz.Unknown
	}

	r.record(op)
}
