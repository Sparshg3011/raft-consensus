package linz

import "testing"

// Small builders, so the histories below read like the timelines they describe.

func put(key, value string, start, end int64) Op {
	return Op{Key: key, Kind: Put, Value: value, Invoked: start, Returned: end}
}

func get(key, value string, found bool, start, end int64) Op {
	return Op{Key: key, Kind: Get, GotValue: value, GotFound: found, Invoked: start, Returned: end}
}

func del(key string, found bool, start, end int64) Op {
	return Op{Key: key, Kind: Delete, GotFound: found, Invoked: start, Returned: end}
}

func cas(key, expect, value string, swapped bool, start, end int64) Op {
	return Op{Key: key, Kind: CAS, Expect: expect, Value: value, Swapped: swapped,
		Invoked: start, Returned: end}
}

func unknown(op Op) Op {
	op.Outcome = Unknown
	return op
}

func mustPass(t *testing.T, name string, h History) {
	t.Helper()
	if err := Check(h); err != nil {
		t.Errorf("%s: expected linearizable, got: %v", name, err)
	}
}

func mustFail(t *testing.T, name string, h History) {
	t.Helper()
	if err := Check(h); err == nil {
		t.Errorf("%s: expected a violation, but the history was accepted", name)
	}
}

func TestSequentialHistoriesPass(t *testing.T) {
	mustPass(t, "write then read", History{
		put("k", "a", 0, 10),
		get("k", "a", true, 20, 30),
	})

	mustPass(t, "overwrite", History{
		put("k", "a", 0, 10),
		put("k", "b", 20, 30),
		get("k", "b", true, 40, 50),
	})

	mustPass(t, "delete", History{
		put("k", "a", 0, 10),
		del("k", true, 20, 30),
		get("k", "", false, 40, 50),
	})

	mustPass(t, "read of a missing key", History{
		get("k", "", false, 0, 10),
	})
}

// The failures below are what a broken consensus layer actually looks like.

func TestStaleReadIsCaught(t *testing.T) {
	// The read starts after the write returned, so it cannot miss it.
	mustFail(t, "read misses a completed write", History{
		put("k", "a", 0, 10),
		get("k", "", false, 20, 30),
	})

	mustFail(t, "read returns a superseded value", History{
		put("k", "a", 0, 10),
		put("k", "b", 20, 30),
		get("k", "a", true, 40, 50),
	})
}

func TestLostWriteIsCaught(t *testing.T) {
	// This is the failure mode the whole project exists to rule out: an
	// acknowledged write that a later read cannot see.
	mustFail(t, "acknowledged write vanishes", History{
		put("k", "a", 0, 10),
		put("k", "b", 20, 30),
		del("k", true, 40, 50),
		get("k", "a", true, 60, 70),
	})
}

func TestImpossibleCASIsCaught(t *testing.T) {
	// Both cannot succeed: after the first, the key exists.
	mustFail(t, "two creating swaps both succeed", History{
		cas("k", "", "a", true, 0, 10),
		cas("k", "", "b", true, 20, 30),
	})

	// The key holds "a", so a swap expecting "a" cannot be reported as failed.
	mustFail(t, "swap wrongly reported as failed", History{
		put("k", "a", 0, 10),
		cas("k", "a", "b", false, 20, 30),
	})

	mustPass(t, "swap on a stale expectation fails", History{
		put("k", "a", 0, 10),
		put("k", "b", 20, 30),
		cas("k", "a", "c", false, 40, 50),
	})
}

func TestDeleteResultIsChecked(t *testing.T) {
	mustFail(t, "delete of an existing key reports not found", History{
		put("k", "a", 0, 10),
		del("k", false, 20, 30),
	})
}

// Overlapping operations are free to be ordered whichever way works. This is
// where a naive checker gets it wrong in both directions.
func TestConcurrentOperationsAreOrderedFreely(t *testing.T) {
	mustPass(t, "read overlapping a write may miss it", History{
		put("k", "a", 0, 100),
		get("k", "", false, 10, 50),
	})

	mustPass(t, "read overlapping a write may see it", History{
		put("k", "a", 0, 100),
		get("k", "a", true, 10, 50),
	})

	mustPass(t, "concurrent writes, either order", History{
		put("k", "a", 0, 100),
		put("k", "b", 10, 110),
		get("k", "a", true, 200, 210),
	})

	// But once both writes have returned, a read cannot invent a third value.
	mustFail(t, "read returns a value nobody wrote", History{
		put("k", "a", 0, 100),
		put("k", "b", 10, 110),
		get("k", "c", true, 200, 210),
	})
}

// An operation whose outcome the client never learned may have taken effect at
// any later moment — or never. Both readings have to be available.
func TestUnknownOutcomesAreTreatedAsMaybe(t *testing.T) {
	mustPass(t, "the write did land", History{
		unknown(put("k", "a", 0, 10)),
		get("k", "a", true, 20, 30),
	})

	mustPass(t, "the write never landed", History{
		unknown(put("k", "a", 0, 10)),
		get("k", "", false, 20, 30),
	})

	// The interesting one: the timed-out write takes effect long after the
	// client gave up, in between two reads.
	mustPass(t, "the write landed late", History{
		unknown(put("k", "a", 0, 10)),
		get("k", "", false, 20, 30),
		get("k", "a", true, 40, 50),
	})

	// An unknown outcome is not a licence for anything at all: nobody ever
	// wrote "b".
	mustFail(t, "unknown does not excuse an invented value", History{
		unknown(put("k", "a", 0, 10)),
		get("k", "b", true, 20, 30),
	})
}

func TestKeysAreIndependent(t *testing.T) {
	mustPass(t, "separate keys do not interfere", History{
		put("a", "1", 0, 10),
		put("b", "2", 5, 15),
		get("a", "1", true, 20, 30),
		get("b", "2", true, 25, 35),
	})

	// A violation on one key is still a violation.
	mustFail(t, "one bad key spoils the history", History{
		put("a", "1", 0, 10),
		put("b", "2", 5, 15),
		get("a", "1", true, 20, 30),
		get("b", "", false, 25, 35),
	})
}

// A long clean history should be checked quickly — the chunking is what keeps
// this from blowing up.
func TestLongSequentialHistoryIsFast(t *testing.T) {
	var h History
	var at int64
	for i := 0; i < 2000; i++ {
		h = append(h, put("k", "v", at, at+1))
		h = append(h, get("k", "v", true, at+2, at+3))
		at += 4
	}
	mustPass(t, "2000 sequential writes and reads", h)
}
