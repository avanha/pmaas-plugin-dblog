package reader

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/internal/schema"
	"github.com/avanha/pmaas-spi/tracking"
)

// Options tune a Reader. A zero value takes the default.
type Options struct {
	// Lookback is how far back to search for the value of a column that is stored only when it changes.
	Lookback time.Duration
	// MaxRows caps the rows or buckets a query returns.
	MaxRows int
	// QueryTimeout bounds each database query.
	QueryTimeout time.Duration
	// CarryForwardLimit is how long a value is carried forward past its row, for a bucketed range (see
	// tracking.Config.CarryForwardLimit). Zero carries nothing forward.
	CarryForwardLimit time.Duration
	// Limiter limits the queries that restore entities' state. It is shared by the readers of all the entities, since
	// it is the read pool they share that it protects. Nil means no limit.
	Limiter *Limiter
}

const (
	DefaultLookback     = 30 * 24 * time.Hour
	DefaultMaxRows      = 20000
	DefaultQueryTimeout = 10 * time.Second
)

// Reader reads the history of one entity. It uses the database handle it is given, which should be its own pool,
// never the writer's, so that a slow query cannot hold up writing.
type Reader struct {
	db      *sql.DB
	dialect Dialect
	// entity is what queries are built from: the full entity, or on a copy of the reader, the entity restricted to
	// the columns the table has (see attempt).
	entity *schema.Entity
	// full is the entity as declared, which a field is looked up in to tell one that is not in the table yet from one
	// that does not exist.
	full    *schema.Entity
	options Options
	now     func() time.Time
	columns *columnCache
}

var _ tracking.TrackableHistoryRepo = (*Reader)(nil)

func New(db *sql.DB, dialect Dialect, entity *schema.Entity, options Options) (*Reader, error) {
	if entity.TimeField < 0 {
		return nil, fmt.Errorf("entity table %s has no %s field, so it has no history", entity.Table, schema.TimeFieldName)
	}

	if options.Lookback <= 0 {
		options.Lookback = DefaultLookback
	}

	if options.MaxRows <= 0 {
		options.MaxRows = DefaultMaxRows
	}

	if options.QueryTimeout <= 0 {
		options.QueryTimeout = DefaultQueryTimeout
	}

	return &Reader{db: db, dialect: dialect, entity: entity, full: entity, options: options, now: time.Now,
		columns: &columnCache{}}, nil
}

func (r *Reader) query(ctx context.Context, query string, args []any) (*sql.Rows, context.CancelFunc, error) {
	// The wait for a place is part of the caller's time limit, but not of the query's own.
	release, err := r.options.Limiter.acquire(ctx)

	if err != nil {
		return nil, nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, r.options.QueryTimeout)
	rows, err := r.db.QueryContext(ctx, query, args...)

	if err != nil {
		cancel()
		release()

		return nil, nil, err
	}

	return rows, func() {
		cancel()
		release()
	}, nil
}

// scanAll reads every remaining row of rows as normalized values, `width` per row.
func scanAll(rows *sql.Rows, width int, visit func(values []any) error) error {
	for rows.Next() {
		values := make([]any, width)
		pointers := make([]any, width)

		for i := range values {
			pointers[i] = &values[i]
		}

		if err := rows.Scan(pointers...); err != nil {
			return err
		}

		for i := range values {
			values[i] = normalize(values[i])
		}

		if err := visit(values); err != nil {
			return err
		}
	}

	return rows.Err()
}

func (r *Reader) lookbackStart(from time.Time) time.Time {
	return from.Add(-r.options.Lookback)
}

func (r *Reader) endOf(to time.Time) time.Time {
	if to.IsZero() {
		return r.now()
	}

	return to
}

func (r *Reader) limitOf(limit int) int {
	if limit <= 0 || limit > r.options.MaxRows {
		return r.options.MaxRows
	}

	return limit
}

func (r *Reader) toSample(values []any) tracking.DataSample {
	result, row := buildStruct(r.entity, values)
	var data any = result.Interface()

	if r.entity.Restore != nil {
		if err := r.entity.Restore(&data, row); err != nil {
			// A hook that cannot finish a sample leaves it as reflection filled it; the caller still gets the rest.
			_ = err
		}
	}

	sample := tracking.DataSample{Data: data}

	if t, ok := values[r.entity.TimeField].(time.Time); ok {
		sample.LastUpdateTime = t
	}

	return sample
}

func (r *Reader) GetMostRecentSample() tracking.ResultOrError[tracking.DataSample] {
	return r.SampleAsOf(tracking.WithRestore(context.Background()), r.now())
}

func (r *Reader) sampleAsOf(ctx context.Context, at time.Time) tracking.ResultOrError[tracking.DataSample] {
	query, args := asOfQuery(r.dialect, r.entity, at, r.lookbackStart(at))
	rows, cancel, err := r.query(ctx, query, args)

	if err != nil {
		return tracking.ResultOrError[tracking.DataSample]{Error: err}
	}

	defer cancel()
	defer rows.Close()

	var sample *tracking.DataSample

	err = scanAll(rows, len(r.entity.Fields), func(values []any) error {
		s := r.toSample(values)
		sample = &s

		return nil
	})

	if err != nil {
		return tracking.ResultOrError[tracking.DataSample]{Error: err}
	}

	if sample == nil {
		return tracking.ResultOrError[tracking.DataSample]{Error: tracking.ErrNoData}
	}

	return tracking.ResultOrError[tracking.DataSample]{Result: *sample}
}

// baseline reads the value before `before` of each onchange field in fields, to start a carry-forward from.
func (r *Reader) baseline(ctx context.Context, fields []*schema.Field, before time.Time) (map[string]any, error) {
	return r.latestBefore(ctx, onChangeOf(fields), before)
}

// latestBefore reads the newest stored value before a time of each field, by column name. A field with no value in
// the lookback window comes back nil.
func (r *Reader) latestBefore(ctx context.Context, fields []*schema.Field, before time.Time) (map[string]any, error) {
	result := make(map[string]any)

	if len(fields) == 0 {
		return result, nil
	}

	query, args := baselineQuery(r.dialect, r.entity, fields, before, r.lookbackStart(before))
	rows, cancel, err := r.query(ctx, query, args)

	if err != nil {
		return nil, err
	}

	defer cancel()
	defer rows.Close()

	err = scanAll(rows, len(fields), func(values []any) error {
		for i, field := range fields {
			result[field.Column] = values[i]
		}

		return nil
	})

	return result, err
}

func (r *Reader) samples(ctx context.Context, from time.Time, to time.Time, limit int) tracking.ResultOrError[[]tracking.DataSample] {
	limit = r.limitOf(limit)
	fields := allFields(r.entity)

	carry, err := r.baseline(ctx, fields, from)

	if err != nil {
		return tracking.ResultOrError[[]tracking.DataSample]{Error: err}
	}

	query, args := rowsQuery(r.dialect, r.entity, fields, from, r.endOf(to), limit)
	rows, cancel, err := r.query(ctx, query, args)

	if err != nil {
		return tracking.ResultOrError[[]tracking.DataSample]{Error: err}
	}

	defer cancel()
	defer rows.Close()

	var samples []tracking.DataSample
	var previousTime time.Time

	// The time column comes first, then the fields in order, which includes the time column again.
	err = scanAll(rows, len(fields)+1, func(row []any) error {
		if len(samples) >= limit {
			return tracking.ErrTooManyRows
		}

		values := row[1:]
		rowTime, _ := row[0].(time.Time)

		for i, field := range fields {
			if !isOnChange(field) {
				continue
			}

			if values[i] == nil {
				values[i] = carry[field.Column]
			} else {
				carry[field.Column] = values[i]
			}
		}

		if !previousTime.IsZero() && rowTime.Equal(previousTime) {
			return nil
		}

		previousTime = rowTime
		samples = append(samples, r.toSample(values))

		return nil
	})

	if err != nil {
		return tracking.ResultOrError[[]tracking.DataSample]{Error: err}
	}

	return tracking.ResultOrError[[]tracking.DataSample]{Result: samples}
}

func (r *Reader) resolveFields(query tracking.RangeQuery) ([]*schema.Field, error) {
	if len(query.Fields) == 0 {
		return nil, errors.New("a range query needs at least one field")
	}

	fields := make([]*schema.Field, len(query.Fields))

	for i, requested := range query.Fields {
		field, ok := r.entity.Lookup(requested.Field)

		if !ok {
			return nil, r.unknownField(requested.Field)
		}

		fields[i] = field

		if !query.Bucket.IsZero() {
			if err := aggregateAllowed(field, requested.Aggregate); err != nil {
				return nil, err
			}
		}
	}

	return fields, nil
}

func (r *Reader) rangeOf(ctx context.Context, query tracking.RangeQuery) tracking.ResultOrError[tracking.Series] {
	fields, err := r.resolveFields(query)

	if err != nil {
		return tracking.ResultOrError[tracking.Series]{Error: err}
	}

	to := r.endOf(query.To)
	limit := r.limitOf(query.Limit)
	var series tracking.Series

	if query.Bucket.IsZero() {
		series, err = r.rawRange(ctx, fields, query, to, limit)
	} else {
		series, err = r.bucketedRange(ctx, fields, query, to, limit)
	}

	return tracking.ResultOrError[tracking.Series]{Result: series, Error: err}
}

func newSeries(query tracking.RangeQuery) tracking.Series {
	columns := make([]tracking.SeriesColumn, len(query.Fields))

	for i, requested := range query.Fields {
		columns[i].Name = requested.Field
	}

	return tracking.Series{Columns: columns}
}

func (r *Reader) rawRange(ctx context.Context, fields []*schema.Field, query tracking.RangeQuery, to time.Time, limit int) (tracking.Series, error) {
	series := newSeries(query)
	carry, err := r.baseline(ctx, fields, query.From)

	if err != nil {
		return series, err
	}

	sql, args := rowsQuery(r.dialect, r.entity, fields, query.From, to, limit)
	rows, cancel, err := r.query(ctx, sql, args)

	if err != nil {
		return series, err
	}

	defer cancel()
	defer rows.Close()

	var previousTime time.Time
	// The rows fetched, counting those skipped for repeating a time: the query asks for one more than the limit, so more
	// rows than the limit is what says the range has more than was returned.
	fetched := 0

	err = scanAll(rows, len(fields)+1, func(row []any) error {
		rowTime, _ := row[0].(time.Time)
		fetched++

		for i, field := range fields {
			if !isOnChange(field) {
				continue
			}

			if row[i+1] == nil {
				row[i+1] = carry[field.Column]
			} else {
				carry[field.Column] = row[i+1]
			}
		}

		if !previousTime.IsZero() && rowTime.Equal(previousTime) {
			return nil
		}

		if len(series.Times) >= limit {
			return nil
		}

		previousTime = rowTime
		series.Times = append(series.Times, rowTime)

		for i := range fields {
			series.Columns[i].Values = append(series.Columns[i].Values, row[i+1])
		}

		return nil
	})

	series.Truncated = fetched > limit

	return series, err
}

// bucketStarts lists the start of every bucket that overlaps [from, to], oldest first, up to limit.
func bucketStarts(bucket tracking.Bucket, from time.Time, to time.Time, limit int) ([]time.Time, bool, error) {
	var starts []time.Time

	if bucket.CalendarDay {
		location, err := time.LoadLocation(bucket.TimeZone)

		// "Local" loads, but names the server's zone only to this process; the database cannot resolve it.
		if err != nil || bucket.TimeZone == "" || bucket.TimeZone == "Local" {
			return nil, false, fmt.Errorf("invalid time zone %q", bucket.TimeZone)
		}

		local := from.In(location)
		day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, location)

		for !day.After(to) {
			if len(starts) >= limit {
				return starts, true, nil
			}

			starts = append(starts, day)
			day = time.Date(day.Year(), day.Month(), day.Day()+1, 0, 0, 0, 0, location)
		}

		return starts, false, nil
	}

	width := int64(bucket.Width / time.Second)

	if width <= 0 {
		return nil, false, errors.New("a bucket must be at least one second wide")
	}

	for t := math.Floor(float64(from.Unix())/float64(width)) * float64(width); int64(t) <= to.Unix(); t += float64(width) {
		if len(starts) >= limit {
			return starts, true, nil
		}

		starts = append(starts, time.Unix(int64(t), 0))
	}

	return starts, false, nil
}

// carriedValue is the latest value of a column, and the time of the row it is from.
type carriedValue struct {
	value any
	at    time.Time
}

// carriesAcross says whether an aggregate is a value that can be carried across a bucket with no row of its own: a count or a sum of
// nothing is not the previous one.
func carriesAcross(aggregate tracking.Aggregate) bool {
	switch aggregate {
	case tracking.AggregateAvg, tracking.AggregateMin, tracking.AggregateMax, tracking.AggregateLast:
		return true
	}

	return false
}

// carriedBefore reads the newest row before a time, if it is no older than the carry-forward limit, for a range that starts while
// that row's values are still carried forward. It returns the value of each field in it, by position, and the time of the row, which is zero if there is no such row.
func (r *Reader) carriedBefore(ctx context.Context, fields []*schema.Field, before time.Time) ([]carriedValue, time.Time, error) {
	carried := make([]carriedValue, len(fields))
	query, args := lastRowQuery(r.dialect, r.entity, fields, before, before.Add(-r.options.CarryForwardLimit))
	rows, cancel, err := r.query(ctx, query, args)

	if err != nil {
		return nil, time.Time{}, err
	}

	defer cancel()
	defer rows.Close()

	var lastRow time.Time

	err = scanAll(rows, len(fields)+1, func(row []any) error {
		lastRow, _ = row[0].(time.Time)

		for i := range fields {
			if row[i+1] != nil {
				carried[i] = carriedValue{value: row[i+1], at: lastRow}
			}
		}

		return nil
	})

	return carried, lastRow, err
}

// bucketedRange groups the rows into buckets. A bucket with no row has no data, unless the entity sets a carry-forward limit
// (Options.CarryForwardLimit): then it has the previous value of each column, if the last row with a value is no older than the limit
// when the bucket starts. What is carried is the value the previous bucket had, which for an average is its average.
func (r *Reader) bucketedRange(ctx context.Context, fields []*schema.Field, query tracking.RangeQuery, to time.Time, limit int) (tracking.Series, error) {
	series := newSeries(query)
	starts, truncated, err := bucketStarts(query.Bucket, query.From, to, limit)

	if err != nil {
		return series, err
	}

	carry, err := r.baseline(ctx, fields, query.From)

	if err != nil {
		return series, err
	}

	aggregates := make([]tracking.Aggregate, len(query.Fields))

	for i, requested := range query.Fields {
		aggregates[i] = requested.Aggregate
	}

	carryLimit := r.options.CarryForwardLimit
	carrying := carryLimit > 0
	carried := make([]carriedValue, len(fields))
	var lastRow time.Time

	if carrying {
		carried, lastRow, err = r.carriedBefore(ctx, fields, query.From)

		if err != nil {
			return series, err
		}
	}

	sql, args := bucketQuery(r.dialect, r.entity, fields, aggregates, query.Bucket, query.From, to, carrying)
	rows, cancel, err := r.query(ctx, sql, args)

	if err != nil {
		return series, err
	}

	defer cancel()
	defer rows.Close()

	type bucketRow struct {
		count   int64
		lastRow time.Time
		values  []any
	}

	found := make(map[int64]bucketRow)
	first := 2

	if carrying {
		first = 3
	}

	err = scanAll(rows, len(fields)+first, func(row []any) error {
		start, _ := row[0].(time.Time)
		count, _ := row[1].(int64)
		bucket := bucketRow{count: count, values: row[first:]}

		if carrying {
			bucket.lastRow, _ = row[2].(time.Time)
		}

		found[start.Unix()] = bucket

		return nil
	})

	if err != nil {
		return series, err
	}

	series.Truncated = truncated
	series.Times = starts

	for i := range fields {
		series.Columns[i].Values = make([]any, len(starts))
	}

	for position, start := range starts {
		row, ok := found[start.Unix()]

		if !ok {
			// No rows in the bucket: no data, which is not the same as no change, unless values are carried forward.
			if carrying {
				for i, field := range fields {
					if !carriesAcross(aggregates[i]) {
						continue
					}

					previous := carried[i]

					if isOnChange(field) {
						// A row that has no value for it did not change it, so it has carried since the newest row of any kind.
						previous = carriedValue{value: carry[field.Column], at: lastRow}
					}

					if previous.value != nil && !previous.at.IsZero() && start.Sub(previous.at) <= carryLimit {
						series.Columns[i].Values[position] = previous.value
					}
				}
			}

			continue
		}

		for i, field := range fields {
			value := row.values[i]

			if isOnChange(field) {
				if value == nil {
					value = carry[field.Column]
				} else {
					carry[field.Column] = value
				}
			} else if carrying && value != nil && carriesAcross(aggregates[i]) {
				carried[i] = carriedValue{value: value, at: row.lastRow}
			}

			series.Columns[i].Values[position] = value
		}

		if carrying {
			lastRow = row.lastRow
		}
	}

	return series, nil
}

func (r *Reader) transitions(ctx context.Context, query tracking.TransitionsQuery) tracking.ResultOrError[tracking.Transitions] {
	field, ok := r.entity.Lookup(query.Field)

	if !ok {
		return tracking.ResultOrError[tracking.Transitions]{Error: r.unknownField(query.Field)}
	}

	limit := r.limitOf(query.Limit)
	to := r.endOf(query.To)
	var result tracking.Transitions

	start, err := r.latestBefore(ctx, []*schema.Field{field}, query.From)

	if err != nil {
		return tracking.ResultOrError[tracking.Transitions]{Error: err}
	}

	result.Start = start[field.Column]

	sql, args := transitionsQuery(r.dialect, r.entity, field, query.From, to, r.lookbackStart(query.From), limit)
	rows, cancel, err := r.query(ctx, sql, args)

	if err != nil {
		return tracking.ResultOrError[tracking.Transitions]{Error: err}
	}

	defer cancel()
	defer rows.Close()

	err = scanAll(rows, 2, func(values []any) error {
		if len(result.Items) >= limit {
			result.Truncated = true
			return nil
		}

		t, _ := values[0].(time.Time)
		result.Items = append(result.Items, tracking.Transition{Time: t, Value: values[1]})

		return nil
	})

	return tracking.ResultOrError[tracking.Transitions]{Result: result, Error: err}
}

// Runs returns the runs of the server that overlap the range, from the record the writer keeps of starts and stops.
func (r *Reader) Runs(ctx context.Context, from time.Time, to time.Time) tracking.ResultOrError[[]tracking.Run] {
	to = r.endOf(to)
	query, args := runEventsQuery(r.dialect, to, r.options.MaxRows)
	rows, cancel, err := r.query(ctx, query, args)

	if err != nil {
		if r.dialect.IsMissingTable(err) {
			err = tracking.ErrNoData
		}

		return tracking.ResultOrError[[]tracking.Run]{Error: err}
	}

	defer cancel()
	defer rows.Close()

	var events []runEvent

	err = scanAll(rows, 3, func(values []any) error {
		id, _ := values[0].(string)
		kind, _ := values[1].(string)
		at, _ := values[2].(time.Time)
		events = append(events, runEvent{id: id, kind: kind, at: at})

		return nil
	})

	if err != nil {
		return tracking.ResultOrError[[]tracking.Run]{Error: err}
	}

	return tracking.ResultOrError[[]tracking.Run]{Result: overlapping(pairRuns(events), from, to)}
}
