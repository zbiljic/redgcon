package resp

import "testing"

// zeroAllocs fails t when f allocates in any of 100 calls. It counts them as
// one run because AllocsPerRun rounds the average per run down, which would
// hide an allocation that happens once every few calls. The race detector
// allocates for its own bookkeeping, so under it the check is skipped.
func zeroAllocs(t *testing.T, f func()) {
	t.Helper()
	if raceEnabled {
		t.Skip("the race detector allocates")
	}
	n := testing.AllocsPerRun(1, func() {
		for range 100 {
			f()
		}
	})
	if n != 0 {
		t.Fatalf("%v allocations in 100 calls, want 0", n)
	}
}
