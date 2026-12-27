package schema

import (
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/internal/writer"
	"github.com/avanha/pmaas-spi/tracking"
)

// TimeFieldName is the tracked field that holds the time of a row. Every history query orders and ranges by it.
const TimeFieldName = "LastUpdateTime"

// Field is one tracked field of an entity, as stored.
type Field struct {
	// GoName is the name of the field in the tracked struct.
	GoName string
	// Name is the column name as declared, the track tag's name= override or the Go name.
	Name string
	// Column is the column name as the database stores it: lowercase, since unquoted names are folded to lowercase.
	Column    string
	DataType  int
	Mode      int
	Nullable  bool
	MaxLength int
	Type      reflect.Type
	// Source is the struct field, which the writer reads values through.
	Source reflect.StructField
}

// Entity is the stored shape of a tracked entity: its table and its tracked fields, derived from the track tags of
// the entity's data struct. The writer uses it to create the table, the reader to query it.
type Entity struct {
	// Table is the table name as the database stores it, lowercase.
	Table string
	// Type is the entity's tracked struct type.
	Type   reflect.Type
	Fields []Field
	// TimeField is the index in Fields of the field that holds the time of a row, or -1 if there is none.
	TimeField int
	// Restore is the entity's optional hook for completing a restored struct.
	Restore tracking.RestoreFunc

	byName map[string]int
}

var (
	stringType  = reflect.TypeFor[string]()
	int32Type   = reflect.TypeFor[int32]()
	int64Type   = reflect.TypeFor[int64]()
	uint32Type  = reflect.TypeFor[uint32]()
	uint64Type  = reflect.TypeFor[uint64]()
	float32Type = reflect.TypeFor[float32]()
	float64Type = reflect.TypeFor[float64]()
	timeType    = reflect.TypeFor[time.Time]()
)

// ColumnType picks the storage type for a field of the given Go type, unless the track tag named one.
func ColumnType(fieldType reflect.Type, options *FieldOptions) (int, error) {
	if options.DataType != 0 {
		return options.DataType, nil
	}

	switch fieldType {
	case stringType:
		return writer.DataTypeVarChar, nil
	case int32Type, uint32Type:
		return writer.DataTypeInt, nil
	case int64Type, uint64Type:
		return writer.DataTypeBigInt, nil
	case float32Type:
		return writer.DataTypeDecimal, nil
	case float64Type:
		return writer.DataTypeBigDecimal, nil
	case timeType:
		return writer.DataTypeTimestamp, nil
	}

	return 0, fmt.Errorf("unsupported data type: %v", fieldType)
}

// Build derives the stored shape of an entity from its tracking config. Only fields with a track tag are stored.
func Build(config tracking.Config) (*Entity, error) {
	dataStructType := config.Schema.DataStructType

	if dataStructType == nil || dataStructType.Kind() != reflect.Struct {
		return nil, fmt.Errorf("entity %s has no tracked struct type", config.Name)
	}

	entity := &Entity{
		Table:     strings.ToLower(config.Name),
		Type:      dataStructType,
		TimeField: -1,
		Restore:   config.Schema.RestoreFn,
		byName:    make(map[string]int),
	}

	for i := 0; i < dataStructType.NumField(); i++ {
		field := dataStructType.Field(i)
		tagValue, ok := field.Tag.Lookup("track")

		if !ok {
			// We only care about tagged fields
			continue
		}

		options, err := ParseFieldTag(tagValue)

		if err != nil {
			return nil, fmt.Errorf("unable to parse %s field tag: %w", field.Name, err)
		}

		dataType, err := ColumnType(field.Type, &options)

		if err != nil {
			return nil, fmt.Errorf("unable to obtain data type for field %s: %w", field.Name, err)
		}

		name := options.Name

		if name == "" {
			name = field.Name
		}

		entity.Fields = append(entity.Fields, Field{
			GoName:    field.Name,
			Name:      name,
			Column:    strings.ToLower(name),
			DataType:  dataType,
			Mode:      options.Mode,
			Nullable:  options.Nullable,
			MaxLength: options.MaxLength,
			Type:      field.Type,
			Source:    field,
		})

		position := len(entity.Fields) - 1
		entity.byName[strings.ToLower(field.Name)] = position
		entity.byName[strings.ToLower(name)] = position

		if field.Name == TimeFieldName {
			entity.TimeField = position
		}
	}

	return entity, nil
}

// Lookup finds a field by the Go name or the column name, ignoring case.
func (e *Entity) Lookup(name string) (*Field, bool) {
	position, ok := e.byName[strings.ToLower(name)]

	if !ok {
		return nil, false
	}

	return &e.Fields[position], true
}

// Columns returns the fields as the writer's column declarations, in the order of the tracked struct.
func (e *Entity) Columns() []writer.Column {
	columns := make([]writer.Column, len(e.Fields))

	for i, field := range e.Fields {
		columns[i] = writer.Column{
			Name:      field.Name,
			DataType:  field.DataType,
			Nullable:  field.Nullable,
			Mode:      field.Mode,
			MaxLength: field.MaxLength,
			Field:     field.Source,
		}
	}

	return columns
}

// Restricted returns a copy of the entity with only the fields whose column is in `columns`, in the same order. It is
// the entity as a table that lacks some of the columns can serve it: the table the writer has not yet added the
// columns of a newer version to. The time field is -1 if the time column is not there.
func (e *Entity) Restricted(columns map[string]bool) *Entity {
	restricted := &Entity{
		Table:     e.Table,
		Type:      e.Type,
		TimeField: -1,
		Restore:   e.Restore,
		byName:    make(map[string]int),
	}

	for i := range e.Fields {
		if !columns[e.Fields[i].Column] {
			continue
		}

		restricted.Fields = append(restricted.Fields, e.Fields[i])
		position := len(restricted.Fields) - 1
		restricted.byName[strings.ToLower(e.Fields[i].GoName)] = position
		restricted.byName[strings.ToLower(e.Fields[i].Name)] = position

		if e.Fields[i].GoName == TimeFieldName {
			restricted.TimeField = position
		}
	}

	return restricted
}
