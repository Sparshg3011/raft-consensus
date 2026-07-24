// Package linz checks whether a recorded history could have come from a single
// correct key-value store — that is, whether it is linearizable.
//
// Linearizable means each operation appears to take effect at one instant
// somewhere between the client sending it and receiving the reply, and that the
// resulting order is a legal sequential execution. It is the strongest
// single-object consistency guarantee, and it is what a Raft-backed store is
// supposed to provide.
//
// Checking it is the whole point of the chaos suite: a cluster can survive
// every crash you throw at it and still be wrong. This is what catches that.
package linz

import "fmt"

// Kind is the operation performed.
type Kind int

const (
	Get Kind = iota
	Put
	Delete
	CAS
)

func (k Kind) String() string {
	switch k {
	case Get:
		return "get"
	case Put:
		return "put"
	case Delete:
		return "delete"
	case CAS:
		return "cas"
	default:
		return fmt.Sprintf("kind(%d)", int(k))
	}
}

// Outcome is what the client learned about its request.
type Outcome int

const (
	// OK means the server answered. The operation definitely took effect, and
	// its result has to fit the ordering.
	OK Outcome = iota

	// Unknown means the client never found out — a timeout, a connection
	// dropped, a leader lost mid-write. The operation may have taken effect at
	// any point after it was sent, or never at all. Both have to be allowed,
	// which is precisely what makes these histories interesting.
	Unknown
)

// Op is one operation as observed by a client.
//
// Failed operations — ones the cluster definitively rejected, like a write to a
// follower that never entered any log — do not belong in a history at all.
// They never happened, so they constrain nothing.
type Op struct {
	Client int
	Key    string
	Kind   Kind

	// Value is the value written by Put and CAS.
	Value string
	// Expect is the value CAS required to already be there.
	Expect string

	// Observed results, only meaningful when Outcome is OK.
	GotValue string
	GotFound bool
	Swapped  bool

	Outcome Outcome

	// Invoked and Returned bracket the operation in real time. The order the
	// checker settles on must respect these: an operation that returned before
	// another was sent has to come first.
	Invoked  int64
	Returned int64

	// seq is the operation's position once a per-key history has been sorted.
	// The checker uses it to tell carried operations apart; callers never set it.
	seq int
}

// History is a set of operations recorded by one or more clients.
type History []Op

// byKey splits a history into independent per-key histories.
//
// Each key in the store is its own register, and operations on different keys
// never interact. Checking them separately turns one enormous search into
// several small ones, which is the difference between this finishing and not.
func (h History) byKey() map[string]History {
	out := make(map[string]History)
	for _, op := range h {
		out[op.Key] = append(out[op.Key], op)
	}
	return out
}
