package experiment

import (
	"math"
	"testing"
)

func fireSequence(t *testing.T, in *SeededInjector, at Point, n int) []bool {
	t.Helper()
	out := make([]bool, n)
	for i := range out {
		out[i] = in.Fail(at)
	}
	return out
}

func mustInjector(t *testing.T, p Point, rate float64, seed int64) *SeededInjector {
	t.Helper()
	in, err := NewInjector(p, rate, seed)
	if err != nil {
		t.Fatalf("NewInjector(%v, %v, %d) returned error: %v", p, rate, seed, err)
	}
	return in
}

func TestInjectorIsDeterministicForASeed(t *testing.T) {
	a := fireSequence(t, mustInjector(t, BeforePublish, 0.3, 42), BeforePublish, 1000)
	b := fireSequence(t, mustInjector(t, BeforePublish, 0.3, 42), BeforePublish, 1000)
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("call %d: same seed gave %v then %v", i, a[i], b[i])
		}
	}

	c := fireSequence(t, mustInjector(t, BeforePublish, 0.3, 43), BeforePublish, 1000)
	same := true
	for i := range a {
		if a[i] != c[i] {
			same = false
			break
		}
	}
	if same {
		t.Error("seeds 42 and 43 failed on exactly the same 1000 calls; the seed is not reaching the RNG")
	}
}

func TestInjectorHonoursTheRate(t *testing.T) {
	const calls = 200_000
	for _, rate := range []float64{0.001, 0.01, 0.05, 0.5} {
		in := mustInjector(t, AfterPublish, rate, 7)
		fireSequence(t, in, AfterPublish, calls)

		// Seeded, so this is not flaky: it either holds for seed 7 or it never
		// does. Five standard deviations is loose enough to survive a change of
		// RNG and tight enough to catch a rate applied twice or inverted.
		want := rate * calls
		tol := 5 * math.Sqrt(calls*rate*(1-rate))
		if got := float64(in.Fired()); math.Abs(got-want) > tol {
			t.Errorf("rate %v: fired %v of %d, want %v ± %.0f", rate, got, calls, want, tol)
		}
		if in.Draws() != calls {
			t.Errorf("rate %v: Draws() = %d, want %d", rate, in.Draws(), calls)
		}
	}
}

func TestInjectorRateBounds(t *testing.T) {
	never := mustInjector(t, BeforeCommit, 0, 1)
	always := mustInjector(t, BeforeCommit, 1, 1)
	for i := range 10_000 {
		if never.Fail(BeforeCommit) {
			t.Fatalf("rate 0 fired on call %d", i)
		}
		if !always.Fail(BeforeCommit) {
			t.Fatalf("rate 1 did not fire on call %d", i)
		}
	}
}

func TestInjectorFiresOnlyAtItsPoint(t *testing.T) {
	in := mustInjector(t, BeforeCommit, 1, 1)
	for _, p := range []Point{BeforePublish, AfterPublish} {
		if in.Fail(p) {
			t.Errorf("injector for %v fired at %v", BeforeCommit, p)
		}
	}
	if in.Draws() != 0 {
		t.Errorf("calls at other points drew from the RNG: Draws() = %d, want 0", in.Draws())
	}
}

func TestInjectorIgnoresOtherPointsWhenDrawing(t *testing.T) {
	// Interleaving calls at other points must not shift which calls at the
	// chosen point fail; otherwise a mode's results would depend on how many
	// hooks it happens to pass.
	plain := fireSequence(t, mustInjector(t, AfterPublish, 0.2, 99), AfterPublish, 500)

	in := mustInjector(t, AfterPublish, 0.2, 99)
	for i, want := range plain {
		in.Fail(BeforeCommit)
		in.Fail(BeforePublish)
		if got := in.Fail(AfterPublish); got != want {
			t.Fatalf("call %d: interleaved = %v, plain = %v", i, got, want)
		}
	}
}

func TestNewInjectorRejectsBadArguments(t *testing.T) {
	tests := []struct {
		name  string
		point Point
		rate  float64
	}{
		{"negative rate", BeforePublish, -0.01},
		{"rate above one", BeforePublish, 1.01},
		{"NaN rate", BeforePublish, math.NaN()},
		{"zero point", 0, 0.5},
		{"unknown point", Point(99), 0.5},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := NewInjector(tt.point, tt.rate, 1); err == nil {
				t.Errorf("NewInjector(%v, %v) succeeded, want an error", tt.point, tt.rate)
			}
		})
	}
}
