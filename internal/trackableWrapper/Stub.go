package trackableWrapper

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/avanha/pmaas-spi/tracking"
)

// ErrStubClosed is returned by a closed stub, which is what an entity holds once the plugin stops or the entity is
// deregistered.
var ErrStubClosed = errors.New("history repo is closed")

// Stub is the history repo handed to an entity. The reader behind it is safe to use from any goroutine, so the stub
// only needs to be able to be cut off, after which every call fails at once instead of reaching a closed database.
type Stub struct {
	log  *slog.Logger
	name string
	repo atomic.Pointer[tracking.TrackableHistoryRepo]
}

func NewStub(log *slog.Logger, name string, repo tracking.TrackableHistoryRepo) *Stub {
	stub := &Stub{log: log, name: name}
	stub.repo.Store(&repo)

	return stub
}

func (s *Stub) Close() {
	s.repo.Store(nil)
}

func (s *Stub) get() tracking.TrackableHistoryRepo {
	repo := s.repo.Load()

	if repo == nil {
		return nil
	}

	return *repo
}

func (s *Stub) GetMostRecentSample() tracking.ResultOrError[tracking.DataSample] {
	repo := s.get()

	if repo == nil {
		return tracking.ResultOrError[tracking.DataSample]{Error: ErrStubClosed}
	}

	return repo.GetMostRecentSample()
}

func (s *Stub) SampleAsOf(ctx context.Context, at time.Time) tracking.ResultOrError[tracking.DataSample] {
	repo := s.get()

	if repo == nil {
		return tracking.ResultOrError[tracking.DataSample]{Error: ErrStubClosed}
	}

	return repo.SampleAsOf(ctx, at)
}

func (s *Stub) Samples(ctx context.Context, from time.Time, to time.Time, limit int) tracking.ResultOrError[[]tracking.DataSample] {
	repo := s.get()

	if repo == nil {
		return tracking.ResultOrError[[]tracking.DataSample]{Error: ErrStubClosed}
	}

	return repo.Samples(ctx, from, to, limit)
}

func (s *Stub) Range(ctx context.Context, query tracking.RangeQuery) tracking.ResultOrError[tracking.Series] {
	repo := s.get()

	if repo == nil {
		return tracking.ResultOrError[tracking.Series]{Error: ErrStubClosed}
	}

	return repo.Range(ctx, query)
}

func (s *Stub) Transitions(ctx context.Context, query tracking.TransitionsQuery) tracking.ResultOrError[tracking.Transitions] {
	repo := s.get()

	if repo == nil {
		return tracking.ResultOrError[tracking.Transitions]{Error: ErrStubClosed}
	}

	return repo.Transitions(ctx, query)
}

func (s *Stub) Runs(ctx context.Context, from time.Time, to time.Time) tracking.ResultOrError[[]tracking.Run] {
	repo := s.get()

	if repo == nil {
		return tracking.ResultOrError[[]tracking.Run]{Error: ErrStubClosed}
	}

	return repo.Runs(ctx, from, to)
}
