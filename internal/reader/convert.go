package reader

import (
	"reflect"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/internal/schema"
)

// normalize reduces what a driver returns for a column to a float64, int64, string, bool or time.Time, or nil.
func normalize(value any) any {
	switch v := value.(type) {
	case int:
		return int64(v)
	case int32:
		return int64(v)
	case float32:
		return float64(v)
	case []byte:
		return string(v)
	case time.Time:
		// The driver returns a time in the zone of the database session, usually UTC, and a time that is shown is shown
		// as it would be if it had been set live, in the zone of the server.
		return v.In(time.Local)
	}

	return value
}

var timeType = reflect.TypeFor[time.Time]()

// assign sets a struct field from a stored value, as far as the types allow, and reports whether it did. A NULL, a
// value that does not fit, and a type that has no plain stored form (such as a slice stored as joined text) are left
// at their zero value for the entity's own restore function to deal with.
func assign(dst reflect.Value, value any) bool {
	if value == nil {
		return false
	}

	switch dst.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		if v, ok := value.(int64); ok && !dst.OverflowInt(v) {
			dst.SetInt(v)
			return true
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if v, ok := value.(int64); ok && v >= 0 && !dst.OverflowUint(uint64(v)) {
			dst.SetUint(uint64(v))
			return true
		}
	case reflect.Float32, reflect.Float64:
		switch v := value.(type) {
		case float64:
			dst.SetFloat(v)
			return true
		case int64:
			dst.SetFloat(float64(v))
			return true
		}
	case reflect.String:
		if v, ok := value.(string); ok {
			dst.SetString(v)
			return true
		}
	case reflect.Bool:
		if v, ok := value.(bool); ok {
			dst.SetBool(v)
			return true
		}
	case reflect.Struct:
		if v, ok := value.(time.Time); ok && dst.Type() == timeType {
			dst.Set(reflect.ValueOf(v))
			return true
		}
	}

	return false
}

// buildStruct creates the entity's tracked struct from stored values, one per entity field in order, and the same
// values by field name for the entity's restore function.
func buildStruct(entity *schema.Entity, values []any) (reflect.Value, map[string]any) {
	result := reflect.New(entity.Type).Elem()
	row := make(map[string]any, len(values))

	for i := range entity.Fields {
		field := &entity.Fields[i]
		row[field.GoName] = values[i]
		assign(result.FieldByIndex(field.Source.Index), values[i])
	}

	return result, row
}
