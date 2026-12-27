package reader

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/internal/schema"
	"github.com/avanha/pmaas-spi/tracking"
)

// columnRecheckInterval is how long a reader that found columns missing from its table goes on using the columns the
// table has, before it tries the full entity again, since the writer adds the missing columns shortly after it starts.
const columnRecheckInterval = 30 * time.Second

// columnCache is what a reader has learned of the columns its table has, shared by the copies of the reader that run
// a query. It is only used after a query has failed for want of a column, so a table that has them all costs nothing.
type columnCache struct {
	mutex      sync.Mutex
	restricted *schema.Entity
	until      time.Time
}

func (c *columnCache) get(now time.Time) *schema.Entity {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if c.restricted != nil && now.Before(c.until) {
		return c.restricted
	}

	return nil
}

func (c *columnCache) set(entity *schema.Entity, until time.Time) {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	c.restricted = entity
	c.until = until
}

// The history is read through these. A table is created by the writer when the entity first registers, and gets the
// columns that a newer version of the entity added when the writer next sees it, which can be after the entity has
// asked for its history. A query for a column that is not there yet fails, and then the reader asks the database what
// columns the table has and answers from those: a field that is not in the table is as good as one that was never
// stored, and comes back as its zero value, or as no data when it is the one that was asked for.

func (r *Reader) SampleAsOf(ctx context.Context, at time.Time) tracking.ResultOrError[tracking.DataSample] {
	return attempt(ctx, r, func(v *Reader) tracking.ResultOrError[tracking.DataSample] { return v.sampleAsOf(ctx, at) })
}

func (r *Reader) Samples(ctx context.Context, from time.Time, to time.Time, limit int) tracking.ResultOrError[[]tracking.DataSample] {
	return attempt(ctx, r, func(v *Reader) tracking.ResultOrError[[]tracking.DataSample] {
		return v.samples(ctx, from, to, limit)
	})
}

func (r *Reader) Range(ctx context.Context, query tracking.RangeQuery) tracking.ResultOrError[tracking.Series] {
	return attempt(ctx, r, func(v *Reader) tracking.ResultOrError[tracking.Series] { return v.rangeOf(ctx, query) })
}

func (r *Reader) Transitions(ctx context.Context, query tracking.TransitionsQuery) tracking.ResultOrError[tracking.Transitions] {
	return attempt(ctx, r, func(v *Reader) tracking.ResultOrError[tracking.Transitions] { return v.transitions(ctx, query) })
}

// attempt runs a read with the reader's entity, or with the restricted one if the table is known to lack columns. If
// the read fails for a missing column, it learns the table's columns and runs the read again with those.
func attempt[T any](ctx context.Context, r *Reader, run func(view *Reader) tracking.ResultOrError[T]) tracking.ResultOrError[T] {
	if restricted := r.columns.get(r.now()); restricted != nil {
		return run(r.viewOf(restricted))
	}

	result := run(r)

	if result.Error == nil || !r.dialect.IsMissingColumn(result.Error) {
		return result
	}

	restricted, err := r.discoverColumns(ctx)

	if errors.Is(err, tracking.ErrNoData) {
		result.Error = err

		return result
	}

	if err != nil {
		// Say what the reader could not do, not why it could not find out.
		return result
	}

	return run(r.viewOf(restricted))
}

// viewOf is a copy of the reader that builds its queries from another entity.
func (r *Reader) viewOf(entity *schema.Entity) *Reader {
	view := *r
	view.entity = entity

	return &view
}

// discoverColumns asks the database which of the entity's columns the table has. A table with none of them, or without
// the time column, has no history to read.
func (r *Reader) discoverColumns(ctx context.Context) (*schema.Entity, error) {
	rows, cancel, err := r.query(ctx, r.dialect.ColumnsQuery(), []any{r.full.Table})

	if err != nil {
		return nil, err
	}

	defer cancel()
	defer rows.Close()

	present := make(map[string]bool)

	err = scanAll(rows, 1, func(values []any) error {
		if name, ok := values[0].(string); ok {
			present[name] = true
		}

		return nil
	})

	if err != nil {
		return nil, err
	}

	restricted := r.full.Restricted(present)

	if restricted.TimeField < 0 {
		return nil, tracking.ErrNoData
	}

	r.columns.set(restricted, r.now().Add(columnRecheckInterval))

	return restricted, nil
}

// unknownField is the error for a field that was asked for and is not in the entity being read: no data if the entity
// declares it and the table does not have it yet, otherwise a mistake of the caller.
func (r *Reader) unknownField(name string) error {
	if _, declared := r.full.Lookup(name); declared {
		return tracking.ErrNoData
	}

	return fmt.Errorf("unknown field %q", name)
}
