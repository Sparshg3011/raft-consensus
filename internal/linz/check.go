package linz

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// maxChunk bounds how many operations one search may consider at once. The
// search is exponential in the worst case, so a history too tangled to break
// below this is reported rather than run forever.
const maxChunk = 62

// state is one key's value in the model store.
type state struct {
	value  string
	exists bool
}

// result is what a correct store would have returned.
type result struct {
	value   string
	found   bool
	swapped bool
}

// apply runs an operation against the model, returning the new state and the
// answer the client should have seen.
func (s state) apply(op Op) (state, result) {
	switch op.Kind {
	case Get:
		return s, result{value: s.value, found: s.exists}

	case Put:
		return state{value: op.Value, exists: true}, result{}

	case Delete:
		return state{}, result{found: s.exists}

	case CAS:
		// An empty expectation means the key must not exist.
		if (!s.exists && op.Expect == "") || (s.exists && s.value == op.Expect) {
			return state{value: op.Value, exists: true}, result{swapped: true}
		}
		return s, result{value: s.value, found: s.exists}

	default:
		return s, result{}
	}
}

// matches reports whether what the client observed is consistent with what the
// model says should have happened at this point in the order.
func (r result) matches(op Op) bool {
	// The client never learned the answer, so any answer is consistent.
	if op.Outcome == Unknown {
		return true
	}

	switch op.Kind {
	case Get:
		return r.value == op.GotValue && r.found == op.GotFound
	case Delete:
		return r.found == op.GotFound
	case CAS:
		// Only the swap verdict is checked. It already encodes whether the
		// expected value was present, which is the part worth verifying.
		return r.swapped == op.Swapped
	default: // Put always succeeds
		return true
	}
}

// Check reports whether a history is linearizable, returning nil if it is.
func Check(h History) error {
	for key, ops := range h.byKey() {
		if err := checkKey(ops); err != nil {
			return fmt.Errorf("key %q: %w", key, err)
		}
	}
	return nil
}

// frame is a point the history could have reached: the value the key holds,
// plus the operations whose fate is still open.
type frame struct {
	state state
	// carried holds operations with an unknown outcome that have not been
	// placed yet. They may still take effect at any later point, or never, so
	// they travel along until the history ends.
	carried History
}

// checkKey verifies the operations on a single key.
//
// The history is cut into windows at moments when no acknowledged operation is
// in flight. Everything in one window must be ordered before everything in the
// next, so each window can be searched on its own — which is what keeps an
// exponential algorithm usable on a history of thousands of operations.
func checkKey(ops History) error {
	sorted := append(History(nil), ops...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Invoked < sorted[j].Invoked })
	for i := range sorted {
		sorted[i].seq = i
	}

	frames := []frame{{}}

	for _, window := range windows(sorted) {
		seen := make(map[string]bool)
		var next []frame

		for _, f := range frames {
			combined := append(append(History(nil), f.carried...), window...)
			if len(combined) > maxChunk {
				return fmt.Errorf("history is too concurrent to check (%d overlapping operations)", len(combined))
			}

			for _, out := range newSearch(combined).outcomes(f.state) {
				key := frameKey(out.state, out.carried)
				if seen[key] {
					continue
				}
				seen[key] = true
				next = append(next, out)
			}
		}

		if len(next) == 0 {
			return fmt.Errorf("no ordering of %d operations is consistent", len(window))
		}
		frames = next
	}
	return nil
}

// windows splits a history at moments when no acknowledged operation is in
// flight.
//
// Operations with an unknown outcome deliberately do not hold a window open.
// They cannot be pinned to one, since they might have taken effect at any later
// point; instead they are carried forward from window to window and stay
// available to be placed until the history runs out.
func windows(sorted History) []History {
	var out []History
	var current History
	var openUntil int64 = math.MinInt64

	for _, op := range sorted {
		if len(current) > 0 && op.Invoked > openUntil {
			out = append(out, current)
			current = nil
		}
		current = append(current, op)

		if op.Outcome != Unknown && op.Returned > openUntil {
			openUntil = op.Returned
		}
	}
	if len(current) > 0 {
		out = append(out, current)
	}
	return out
}

func frameKey(s state, carried History) string {
	var b strings.Builder
	b.WriteString(strconv.FormatBool(s.exists))
	b.WriteByte('|')
	b.WriteString(s.value)
	for _, op := range carried {
		b.WriteByte(',')
		b.WriteString(strconv.Itoa(op.seq))
	}
	return b.String()
}

type search struct {
	ops History
	// deadline[i] is the latest point op i may be linearized. Operations with
	// an unknown outcome have no deadline at all.
	deadline []int64
	// required is the set of operations that definitely happened and so must
	// appear in the ordering.
	required uint64

	// memo caches the frames reachable from a given point. A point is fully
	// described by what has been placed and the state that left behind, so the
	// same suffix is never explored twice.
	memo map[memoKey][]frame
}

type memoKey struct {
	done  uint64
	state state
}

func newSearch(ops History) *search {
	s := &search{
		ops:      ops,
		deadline: make([]int64, len(ops)),
		memo:     make(map[memoKey][]frame),
	}
	for i, op := range ops {
		if op.Outcome == Unknown {
			s.deadline[i] = math.MaxInt64
		} else {
			s.deadline[i] = op.Returned
			s.required |= 1 << i
		}
	}
	return s
}

// outcomes returns every frame this window could finish in. An empty result
// means no valid ordering exists at all.
func (s *search) outcomes(from state) []frame {
	return s.step(0, from)
}

func (s *search) step(done uint64, current state) []frame {
	key := memoKey{done: done, state: current}
	if cached, ok := s.memo[key]; ok {
		return cached
	}

	var found []frame
	seen := make(map[string]bool)
	add := func(f frame) {
		k := frameKey(f.state, f.carried)
		if !seen[k] {
			seen[k] = true
			found = append(found, f)
		}
	}

	// Every operation that definitely happened has been placed, so stopping
	// here is a valid ordering — whatever unknown operations are left simply
	// have not taken effect yet. The search carries on anyway: placing one of
	// those is also valid and may lead somewhere else.
	if done&s.required == s.required {
		add(frame{state: current, carried: s.unplaced(done)})
	}

	// The earliest deadline among the operations still to be placed. Anything
	// invoked after that point cannot go next — it was not even sent until
	// after the other operation had already returned.
	var limit int64 = math.MaxInt64
	for i := range s.ops {
		if done&(1<<i) == 0 && s.deadline[i] < limit {
			limit = s.deadline[i]
		}
	}

	for i, op := range s.ops {
		if done&(1<<i) != 0 || op.Invoked > limit {
			continue
		}

		next, res := current.apply(op)
		if !res.matches(op) {
			continue
		}
		for _, f := range s.step(done|(1<<i), next) {
			add(f)
		}
	}

	s.memo[key] = found
	return found
}

// unplaced lists the operations not yet in the ordering. By the time this is
// called every required operation has been placed, so what comes back is
// exactly the unknown ones still hanging.
func (s *search) unplaced(done uint64) History {
	var out History
	for i, op := range s.ops {
		if done&(1<<i) == 0 {
			out = append(out, op)
		}
	}
	return out
}
