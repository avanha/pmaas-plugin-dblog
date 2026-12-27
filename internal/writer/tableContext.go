package writer

import (
	"reflect"
	"time"
)

type TableContext struct {
	tableName          string
	columns            []columnWithDeclaration
	fields             []reflect.StructField
	insertStatement    string
	hasOnChangeColumns bool
	previousArgs       []any
	// lastFullRowTime is when a row with every onchange column filled in was last stored. The zero value means none
	// has been since the process started, so the next row is a full one.
	lastFullRowTime time.Time
}
