// Package reader answers history queries from the tables the writer fills. The SQL that differs between databases is
// behind Dialect, so supporting another database means another Dialect and not a change to the queries.
package reader

import (
	"fmt"
	"strings"
)

// Dialect is the SQL that differs between databases.
type Dialect interface {
	// QuoteIdentifier quotes a table or column name.
	QuoteIdentifier(name string) string
	// Placeholder is the marker for the n-th (1-based) query parameter.
	Placeholder(position int) string
	// FixedBucketStart is an expression for the start, as a timestamp, of the fixed-width bucket that holds timeExpr.
	// Buckets are aligned to the Unix epoch. widthSecondsParam is a placeholder holding the width in seconds.
	FixedBucketStart(timeExpr string, widthSecondsParam string) string
	// DayBucketStart is an expression for the start of the calendar day, in the named time zone, that holds timeExpr.
	// zoneParam is a placeholder holding the IANA zone name.
	DayBucketStart(timeExpr string, zoneParam string) string
	// LastValue is an aggregate for the value of the latest row that has one. orderExpr orders rows latest first.
	LastValue(valueExpr string, orderExpr string) string
	// ToFloat converts a numeric expression to a double precision value, so that every driver returns it alike.
	ToFloat(expr string) string
}

// Postgres is the Dialect for PostgreSQL.
type Postgres struct{}

func (Postgres) QuoteIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func (Postgres) Placeholder(position int) string {
	return fmt.Sprintf("$%d", position)
}

func (Postgres) FixedBucketStart(timeExpr string, widthSecondsParam string) string {
	return fmt.Sprintf("to_timestamp(floor(extract(epoch from %s) / %s::float8) * %s::float8)",
		timeExpr, widthSecondsParam, widthSecondsParam)
}

func (Postgres) DayBucketStart(timeExpr string, zoneParam string) string {
	return fmt.Sprintf("(date_trunc('day', %s AT TIME ZONE %s::text) AT TIME ZONE %s::text)",
		timeExpr, zoneParam, zoneParam)
}

func (Postgres) LastValue(valueExpr string, orderExpr string) string {
	return fmt.Sprintf("(array_agg(%s ORDER BY %s) FILTER (WHERE %s IS NOT NULL))[1]", valueExpr, orderExpr, valueExpr)
}

func (Postgres) ToFloat(expr string) string {
	return fmt.Sprintf("(%s)::float8", expr)
}
