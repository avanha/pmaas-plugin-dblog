package reader

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/avanha/pmaas-spi/tracking"
)

func TestLimiter_UnmarkedQueriesAndANilLimiterAreNotLimited(t *testing.T) {
	var nilLimiter *Limiter

	for _, l := range []*Limiter{nilLimiter, NewLimiter(1, 1)} {
		for range 10 {
			release, err := l.acquire(context.Background())

			if err != nil {
				t.Fatal(err)
			}

			defer release()
		}
	}
}

func TestLimiter_AtMostTheLimitOfRestoresRunAtOnce(t *testing.T) {
	l := NewLimiter(2, 1)
	var running, peak atomic.Int32
	var wg sync.WaitGroup

	for range 8 {
		wg.Go(func() {
			release, err := l.acquire(tracking.WithRestore(context.Background()))

			if err != nil {
				t.Error(err)
				return
			}

			now := running.Add(1)

			for {
				old := peak.Load()

				if now <= old || peak.CompareAndSwap(old, now) {
					break
				}
			}

			time.Sleep(10 * time.Millisecond)
			running.Add(-1)
			release()
		})
	}

	wg.Wait()

	if peak.Load() != 2 {
		t.Fatalf("expected at most 2 at once, and 2 to be reached, got a peak of %d", peak.Load())
	}
}

func TestLimiter_BackgroundRestoresNeverTakeTheLastPlaceFromAForegroundOne(t *testing.T) {
	l := NewLimiter(2, 1)
	background := tracking.WithBackgroundRestore(context.Background())

	first, err := l.acquire(background)

	if err != nil {
		t.Fatal(err)
	}

	// A second background restore has to wait, though a restore place is free.
	ctx, cancel := context.WithTimeout(background, 30*time.Millisecond)
	defer cancel()

	if _, err := l.acquire(ctx); err == nil {
		t.Fatal("a second background restore must wait for the first")
	}

	// A foreground restore gets the free place at once.
	foreground, err := l.acquire(tracking.WithRestore(context.Background()))

	if err != nil {
		t.Fatalf("a foreground restore must not be blocked by a background one: %v", err)
	}

	foreground()
	first()
}

func TestLimiter_AWaitEndsWithTheContextAndGivesBackWhatItTook(t *testing.T) {
	l := NewLimiter(1, 1)
	hold, _ := l.acquire(tracking.WithRestore(context.Background()))

	ctx, cancel := context.WithTimeout(tracking.WithBackgroundRestore(context.Background()), 30*time.Millisecond)
	defer cancel()

	if _, err := l.acquire(ctx); err == nil {
		t.Fatal("expected the wait to end with the context")
	}

	hold()

	// The background place taken by the failed attempt must have been given back.
	release, err := l.acquire(tracking.WithBackgroundRestore(context.Background()))

	if err != nil {
		t.Fatalf("a failed wait must not leak a place: %v", err)
	}

	release()
}
