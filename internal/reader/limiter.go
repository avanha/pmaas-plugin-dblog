package reader

import (
	"context"

	"github.com/avanha/pmaas-spi/tracking"
)

// Limiter limits how many of the queries that restore entities' state run at once, so that restoring many entities
// at startup cannot use up the whole read pool while a page that is waiting for a graph could use it. Queries from a
// context that is not marked as a restore (see tracking.WithRestore) are not limited at all.
//
// A background restore takes a place among the background places as well as the restore ones, so there are never more
// background restores than the background limit, and, since that is less than the restore limit, a foreground restore
// always has a place that background ones cannot take.
type Limiter struct {
	restores   chan struct{}
	background chan struct{}
}

// NewLimiter creates a limiter allowing the given numbers of restore queries, in all, and of those that are background
// ones. The background limit is kept below the restore limit.
func NewLimiter(restores int, background int) *Limiter {
	restores = max(restores, 1)
	background = min(max(background, 1), max(restores-1, 1))

	return &Limiter{
		restores:   make(chan struct{}, restores),
		background: make(chan struct{}, background),
	}
}

// acquire waits for a place for a query with the context, and returns the function that gives it back. It returns an
// error if the context ends first. A nil limiter and an unmarked context are not limited.
func (l *Limiter) acquire(ctx context.Context) (func(), error) {
	if l == nil || !tracking.IsRestore(ctx) {
		return func() {}, nil
	}

	releases := make([]func(), 0, 2)
	release := func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
	}

	if tracking.IsBackgroundRestore(ctx) {
		if err := take(ctx, l.background); err != nil {
			return nil, err
		}

		releases = append(releases, func() { <-l.background })
	}

	if err := take(ctx, l.restores); err != nil {
		release()
		return nil, err
	}

	releases = append(releases, func() { <-l.restores })

	return release, nil
}

func take(ctx context.Context, places chan struct{}) error {
	select {
	case places <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
