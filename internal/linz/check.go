package linz

import (
	"fmt"
	"math"
	"sort"
)

// maxChunk bounds how many operations one search may consider at once. The
// search is exponential in the worst case, so a history too tangled to split
// below this is reported rather than run until the heat death of the universe.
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
		// expected value was present, which is the interesting part.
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

// checkKey verifies the operations on a single key.
func checkKey(ops History) error {
	sorted := append(History(nil), ops...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Invoked < sorted[j].Invoked })

	// Chunks are checked in order, each starting from wherever the previous one
	// could have finished.
	//
	// Note the plural: a chunk of concurrent operations can legitimately end in
	// more than one state, depending on the order chosen inside it. Carrying
	// only the first one forward would reject perfectly good histories, so every
	// reachable state is threaded through. In practice the set stays tiny —
	// there are only so many distinct values in flight at once.
	states := []state{{}}

	for _, chunk := range split(sorted) {
		if len(chunk) > maxChunk {
			return fmt.Errorf("history is too concurrent to check (%d overlapping operations)", len(chunk))
		}

		s := newSearch(chunk)
		seen := make(map[state]bool)
		var next []state
		for _, from := range states {
			for _, end := range s.endStates(0, from) {
				if !seen[end] {
					seen[end] = true
					next = append(next, end)
				}
			}
		}
		if len(next) == 0 {
			return fmt.Errorf("no ordering of %d operations is consistent", len(chunk))
		}
		states = next
	}
	return nil
}

// split breaks a history at moments when nothing is in flight. Operations
// either side of such a gap cannot overlap, so they can be checked separately.
//
// An operation with an unknown outcome never closes: it might have taken effect
// at any later point, so it keeps the chunk open behind it.
func split(sorted History) []History {
	var chunks []History
	var current History
	var openUntil int64 = math.MinInt64
	pending := false

	for _, op := range sorted {
		if !pending && op.Invoked > openUntil && len(current) > 0 {
			chunks = append(chunks, current)
			current = nil
		}
		current = append(current, op)

		if op.Outcome == Unknown {
			pending = true
		} else if op.Returned > openUntil {
			openUntil = op.Returned
		}
	}
	if len(current) > 0 {
		chunks = append(chunks, current)
	}
	return chunks
}

type search struct {
	ops History
	// deadline[i] is the latest point op i may be linearized. Operations with
	// an unknown outcome have no deadline at all.
	deadline []int64
	// required is the set of operations that definitely happened and so must
	// appear in the ordering.
	required uint64

	// memo caches the states reachable from a given point. A point is fully
	// described by what has been placed and the state that leaves behind, so
	// the same suffix is never explored twice.
	memo map[memoKey][]state
}

type memoKey struct {
	done  uint64
	state state
}

func newSearch(ops History) *search {
	s := &search{
		ops:      ops,
		deadline: make([]int64, len(ops)),
		memo:     make(map[memoKey][]state),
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

// endStates returns every state this chunk could finish in, given what has
// already been placed and the state that left behind. An empty result means no
// valid ordering exists at all.
func (s *search) endStates(done uint64, current state) []state {
	key := memoKey{done: done, state: current}
	if cached, ok := s.memo[key]; ok {
		return cached
	}

	var found []state
	seen := make(map[state]bool)
	add := func(st state) {
		if !seen[st] {
			seen[st] = true
			found = append(found, st)
		}
	}

	// Every operation that definitely happened has been placed, so stopping
	// here is a valid ordering. Unknown ones left over simply never took
	// effect. We keep searching anyway: placing one of those is *also* valid
	// and may lead somewhere else.
	if done&s.required == s.required {
		add(current)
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
		for _, st := range s.endStates(done|(1<<i), next) {
			add(st)
		}
	}

	s.memo[key] = found
	return found
}
