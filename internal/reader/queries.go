package reader

import (
	"fmt"
	"strings"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/internal/common"
	"github.com/avanha/pmaas-plugin-dblog/internal/runrecord"
	"github.com/avanha/pmaas-plugin-dblog/internal/schema"
	"github.com/avanha/pmaas-plugin-dblog/internal/writer"
	"github.com/avanha/pmaas-spi/tracking"
)

// idColumn breaks ties between rows with the same time, so that "latest" is always one row.
const idColumn = "id"

// builder assembles one query and its parameters. Values only ever reach the database as parameters; the only text
// put into a query is a quoted identifier of the entity's own table or fields.
type builder struct {
	dialect Dialect
	entity  *schema.Entity
	args    []any
}

func newBuilder(dialect Dialect, entity *schema.Entity) *builder {
	return &builder{dialect: dialect, entity: entity}
}

func (b *builder) param(value any) string {
	b.args = append(b.args, value)

	return b.dialect.Placeholder(len(b.args))
}

func (b *builder) q(name string) string {
	return b.dialect.QuoteIdentifier(name)
}

func (b *builder) table() string {
	return b.q(b.entity.Table)
}

func (b *builder) timeColumn() string {
	return b.q(b.entity.Fields[b.entity.TimeField].Column)
}

// newestFirst orders rows latest first, ties broken by insertion order.
func (b *builder) newestFirst() string {
	return fmt.Sprintf("%s DESC, %s DESC", b.timeColumn(), b.q(idColumn))
}

func (b *builder) oldestFirst() string {
	return fmt.Sprintf("%s, %s", b.timeColumn(), b.q(idColumn))
}

// latestValue is a scalar subquery for the newest non-NULL value of a column in the window (low, high]. The upper
// comparison is "<" or "<=" as given. Without it, a column that is stored only when it changes could not be read at
// a time when it has not just changed.
func (b *builder) latestValue(column string, upperOp string, upperParam string, lowerParam string) string {
	return fmt.Sprintf("(SELECT %s FROM %s WHERE %s IS NOT NULL AND %s %s %s AND %s >= %s ORDER BY %s LIMIT 1)",
		b.q(column), b.table(), b.q(column), b.timeColumn(), upperOp, upperParam, b.timeColumn(), lowerParam, b.newestFirst())
}

func joinColumns(fields []*schema.Field, b *builder, prefix string) string {
	names := make([]string, len(fields))

	for i, field := range fields {
		names[i] = prefix + b.q(field.Column)
	}

	return strings.Join(names, ", ")
}

func allFields(entity *schema.Entity) []*schema.Field {
	fields := make([]*schema.Field, len(entity.Fields))

	for i := range entity.Fields {
		fields[i] = &entity.Fields[i]
	}

	return fields
}

func isOnChange(field *schema.Field) bool {
	return field.Mode == common.FieldModeOnChange
}

func onChangeOf(fields []*schema.Field) []*schema.Field {
	var result []*schema.Field

	for _, field := range fields {
		if isOnChange(field) {
			result = append(result, field)
		}
	}

	return result
}

// asOfQuery selects every field as of a time: always columns from the newest row at or before it, onchange columns
// from that row too, or, when it holds NULL, from the newest row since lookbackStart that has a value.
func asOfQuery(dialect Dialect, entity *schema.Entity, at time.Time, lookbackStart time.Time) (string, []any) {
	b := newBuilder(dialect, entity)
	atParam := b.param(at)
	var lookbackParam string

	columns := make([]string, len(entity.Fields))

	for i := range entity.Fields {
		field := &entity.Fields[i]
		column := "r." + b.q(field.Column)

		if isOnChange(field) {
			// An entity with no onchange fields has no lookback placeholder.
			if lookbackParam == "" {
				lookbackParam = b.param(lookbackStart)
			}
			column = fmt.Sprintf("COALESCE(%s, %s)", column, b.latestValue(field.Column, "<=", atParam, lookbackParam))
		}

		columns[i] = column
	}

	query := fmt.Sprintf("SELECT %s FROM (SELECT * FROM %s WHERE %s <= %s ORDER BY %s LIMIT 1) r",
		strings.Join(columns, ", "), b.table(), b.timeColumn(), atParam, b.newestFirst())

	return query, b.args
}

// baselineQuery selects the newest value before a time of each given onchange field, in one row, to start a
// carry-forward from. A field with no value in the lookback window comes back NULL.
func baselineQuery(dialect Dialect, entity *schema.Entity, fields []*schema.Field, before time.Time, lookbackStart time.Time) (string, []any) {
	b := newBuilder(dialect, entity)
	beforeParam := b.param(before)
	lookbackParam := b.param(lookbackStart)

	columns := make([]string, len(fields))

	for i, field := range fields {
		columns[i] = b.latestValue(field.Column, "<", beforeParam, lookbackParam)
	}

	return "SELECT " + strings.Join(columns, ", "), b.args
}

// rowsQuery selects the given fields of the rows in [from, to], oldest first. The time column is always the first
// column selected. One more row than the limit is asked for, so that the caller can tell the limit was hit.
func rowsQuery(dialect Dialect, entity *schema.Entity, fields []*schema.Field, from time.Time, to time.Time, limit int) (string, []any) {
	b := newBuilder(dialect, entity)
	fromParam := b.param(from)
	toParam := b.param(to)
	limitParam := b.param(limit + 1)

	query := fmt.Sprintf("SELECT %s, %s FROM %s WHERE %s >= %s AND %s <= %s ORDER BY %s LIMIT %s",
		b.timeColumn(), joinColumns(fields, b, ""), b.table(),
		b.timeColumn(), fromParam, b.timeColumn(), toParam, b.oldestFirst(), limitParam)

	return query, b.args
}

// lastRowQuery selects the newest row before a time and not before another, with the time of the row first and then the given
// fields. It is the row whose values a range that starts after it is still carrying forward.
func lastRowQuery(dialect Dialect, entity *schema.Entity, fields []*schema.Field, before time.Time, notBefore time.Time) (string, []any) {
	b := newBuilder(dialect, entity)
	beforeParam := b.param(before)
	notBeforeParam := b.param(notBefore)

	columns := b.timeColumn()

	if len(fields) > 0 {
		columns += ", " + joinColumns(fields, b, "")
	}

	query := fmt.Sprintf("SELECT %s FROM %s WHERE %s < %s AND %s >= %s ORDER BY %s LIMIT 1",
		columns, b.table(), b.timeColumn(), beforeParam, b.timeColumn(), notBeforeParam, b.newestFirst())

	return query, b.args
}

// runEventsQuery selects the newest `limit` rows of the run table up to a time, oldest first. The rows are few: two for each
// start of the server.
func runEventsQuery(dialect Dialect, to time.Time, limit int) (string, []any) {
	var args []any
	param := func(value any) string {
		args = append(args, value)

		return dialect.Placeholder(len(args))
	}

	table := dialect.QuoteIdentifier(runrecord.TableName)
	runId, event, at, id := dialect.QuoteIdentifier("runid"), dialect.QuoteIdentifier("event"),
		dialect.QuoteIdentifier("eventtime"), dialect.QuoteIdentifier(idColumn)
	toParam := param(to)
	limitParam := param(limit)

	query := fmt.Sprintf("SELECT %s, %s, %s FROM (SELECT %s, %s, %s, %s FROM %s WHERE %s <= %s ORDER BY %s DESC, %s DESC LIMIT %s) newest ORDER BY %s, %s",
		runId, event, at, runId, event, at, id, table, at, toParam, at, id, limitParam, at, id)

	return query, args
}

// aggregateAllowed reports whether a field's data type supports an aggregate.
func aggregateAllowed(field *schema.Field, aggregate tracking.Aggregate) error {
	if isOnChange(field) {
		if aggregate != tracking.AggregateLast {
			return fmt.Errorf("field %s is stored only when it changes, so it supports only the last aggregate", field.Name)
		}

		return nil
	}

	switch aggregate {
	case tracking.AggregateLast, tracking.AggregateCount, tracking.AggregateMin, tracking.AggregateMax:
		return nil
	case tracking.AggregateAvg, tracking.AggregateSum:
		switch field.DataType {
		case writer.DataTypeInt, writer.DataTypeBigInt, writer.DataTypeDecimal, writer.DataTypeBigDecimal:
			return nil
		}

		return fmt.Errorf("field %s is not numeric, so it cannot be averaged or summed", field.Name)
	}

	return fmt.Errorf("field %s: unknown aggregate %d", field.Name, aggregate)
}

func aggregateExpression(b *builder, field *schema.Field, aggregate tracking.Aggregate) string {
	column := b.q(field.Column)

	switch aggregate {
	case tracking.AggregateAvg:
		return b.dialect.ToFloat("avg(" + column + ")")
	case tracking.AggregateSum:
		return b.dialect.ToFloat("sum(" + column + ")")
	case tracking.AggregateMin:
		return "min(" + column + ")"
	case tracking.AggregateMax:
		return "max(" + column + ")"
	case tracking.AggregateCount:
		return "count(" + column + ")"
	default:
		return b.dialect.LastValue(column, b.newestFirst())
	}
}

// bucketQuery groups the rows in [from, to] into buckets and aggregates the fields. The first column is the start of
// the bucket, the second the number of rows in it, then, if withLastRow, the time of the newest row in it, then one column
// per field, in the order given.
func bucketQuery(dialect Dialect, entity *schema.Entity, fields []*schema.Field, aggregates []tracking.Aggregate,
	bucket tracking.Bucket, from time.Time, to time.Time, withLastRow bool) (string, []any) {
	b := newBuilder(dialect, entity)
	fromParam := b.param(from)
	toParam := b.param(to)

	var bucketExpr string

	if bucket.CalendarDay {
		bucketExpr = dialect.DayBucketStart(b.timeColumn(), b.param(bucket.TimeZone))
	} else {
		bucketExpr = dialect.FixedBucketStart(b.timeColumn(), b.param(bucket.Width.Seconds()))
	}

	columns := []string{bucketExpr, "count(*)"}

	if withLastRow {
		columns = append(columns, "max("+b.timeColumn()+")")
	}

	for i, field := range fields {
		columns = append(columns, aggregateExpression(b, field, aggregates[i]))
	}

	query := fmt.Sprintf("SELECT %s FROM %s WHERE %s >= %s AND %s <= %s GROUP BY 1 ORDER BY 1",
		strings.Join(columns, ", "), b.table(), b.timeColumn(), fromParam, b.timeColumn(), toParam)

	return query, b.args
}

// transitionsQuery selects the rows of a field, in [from, to], whose value differs from the value stored before it.
// The previous value is looked up from lookbackStart, so the first row in the range is compared with what came
// before the range.
func transitionsQuery(dialect Dialect, entity *schema.Entity, field *schema.Field, from time.Time, to time.Time,
	lookbackStart time.Time, limit int) (string, []any) {
	b := newBuilder(dialect, entity)
	lookbackParam := b.param(lookbackStart)
	toParam := b.param(to)
	fromParam := b.param(from)
	limitParam := b.param(limit + 1)
	column := b.q(field.Column)

	query := fmt.Sprintf(
		"SELECT t, v FROM (SELECT %s AS t, %s AS v, %s AS id, LAG(%s) OVER (ORDER BY %s) AS prev FROM %s "+
			"WHERE %s IS NOT NULL AND %s >= %s AND %s <= %s) x "+
			"WHERE t >= %s AND (prev IS NULL OR v IS DISTINCT FROM prev) ORDER BY t, id LIMIT %s",
		b.timeColumn(), column, b.q(idColumn), column, b.oldestFirst(), b.table(),
		column, b.timeColumn(), lookbackParam, b.timeColumn(), toParam, fromParam, limitParam)

	return query, b.args
}
