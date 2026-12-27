package schema

import (
	"reflect"
	"testing"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/internal/common"
	"github.com/avanha/pmaas-plugin-dblog/internal/writer"
	"github.com/avanha/pmaas-spi/tracking"
)

type sampleData struct {
	Name           string        `track:"onchange,maxLength=40"`
	Addresses      []string      `track:"onchange,name=Address_List,dataType=varchar,maxLength=150"`
	Temperature    float32       `track:"always"`
	Humidity       float32       `track:"always,nullable"`
	RoundTrip      time.Duration `track:"always,dataType=bigint"`
	Untracked      int           // no track tag: not stored
	LastUpdateTime time.Time     `track:"always"`
}

func sampleConfig() tracking.Config {
	return tracking.Config{
		Name:   "Host_Basement_Switch",
		Schema: tracking.Schema{DataStructType: reflect.TypeFor[sampleData]()},
	}
}

func TestColumnType_PicksTheStorageTypeFromTheGoType(t *testing.T) {
	cases := []struct {
		goType   reflect.Type
		expected int
	}{
		{reflect.TypeFor[string](), writer.DataTypeVarChar},
		{reflect.TypeFor[int32](), writer.DataTypeInt},
		{reflect.TypeFor[uint32](), writer.DataTypeInt},
		{reflect.TypeFor[int64](), writer.DataTypeBigInt},
		{reflect.TypeFor[uint64](), writer.DataTypeBigInt},
		{reflect.TypeFor[float32](), writer.DataTypeDecimal},
		{reflect.TypeFor[float64](), writer.DataTypeBigDecimal},
		{reflect.TypeFor[time.Time](), writer.DataTypeTimestamp},
	}

	for _, c := range cases {
		actual, err := ColumnType(c.goType, &FieldOptions{})

		if err != nil {
			t.Fatalf("%v: %v", c.goType, err)
		}

		if actual != c.expected {
			t.Errorf("%v: expected data type %d, got %d", c.goType, c.expected, actual)
		}
	}
}

func TestColumnType_TheTagOverridesAndUnsupportedTypesFail(t *testing.T) {
	actual, err := ColumnType(reflect.TypeFor[[]string](), &FieldOptions{DataType: writer.DataTypeVarChar})

	if err != nil || actual != writer.DataTypeVarChar {
		t.Fatalf("an explicit data type should win: got %d, %v", actual, err)
	}

	if _, err := ColumnType(reflect.TypeFor[[]string](), &FieldOptions{}); err == nil {
		t.Fatal("a slice without a data type must be rejected")
	}
}

func TestBuild_StoresOnlyTaggedFieldsInOrderWithTheirModes(t *testing.T) {
	entity, err := Build(sampleConfig())

	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	if entity.Table != "host_basement_switch" {
		t.Errorf("the table name must be lowercase, got %q", entity.Table)
	}

	names := make([]string, len(entity.Fields))
	for i, f := range entity.Fields {
		names[i] = f.GoName
	}

	expected := []string{"Name", "Addresses", "Temperature", "Humidity", "RoundTrip", "LastUpdateTime"}

	if !reflect.DeepEqual(names, expected) {
		t.Fatalf("expected fields %v, got %v", expected, names)
	}

	if entity.Fields[0].Mode != common.FieldModeOnChange || !entity.Fields[0].Nullable {
		t.Errorf("an onchange field must be nullable: %+v", entity.Fields[0])
	}

	if entity.Fields[2].Mode != common.FieldModeAlways || entity.Fields[2].Nullable {
		t.Errorf("an always field is not nullable unless tagged: %+v", entity.Fields[2])
	}

	if !entity.Fields[3].Nullable {
		t.Errorf("a field tagged nullable must be nullable: %+v", entity.Fields[3])
	}

	if entity.TimeField != 5 {
		t.Errorf("the time field should be LastUpdateTime at 5, got %d", entity.TimeField)
	}
}

func TestBuild_ColumnNameIsTheTagNameOrTheGoNameInLowercase(t *testing.T) {
	entity, err := Build(sampleConfig())

	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	field, ok := entity.Lookup("Addresses")

	if !ok || field.Name != "Address_List" || field.Column != "address_list" {
		t.Fatalf("expected the name override Address_List, got %+v", field)
	}

	byColumn, ok := entity.Lookup("ADDRESS_LIST")

	if !ok || byColumn != field {
		t.Fatalf("a field must be found by its column name too, ignoring case")
	}

	if _, ok := entity.Lookup("Untracked"); ok {
		t.Fatal("an untagged field must not be found")
	}

	columns := entity.Columns()

	if columns[1].Name != "Address_List" || columns[1].DataType != writer.DataTypeVarChar || columns[1].MaxLength != 150 {
		t.Errorf("unexpected writer column %+v", columns[1])
	}
}

func TestBuild_RejectsAMissingStructAndABadTag(t *testing.T) {
	if _, err := Build(tracking.Config{Name: "x"}); err == nil {
		t.Error("a config without a struct type must be rejected")
	}

	type bad struct {
		Value int32 `track:"sometimes"`
	}

	config := tracking.Config{Name: "x", Schema: tracking.Schema{DataStructType: reflect.TypeFor[bad]()}}

	if _, err := Build(config); err == nil {
		t.Error("an unknown track option must be rejected")
	}
}

func TestBuild_AnEntityWithoutLastUpdateTimeHasNoTimeField(t *testing.T) {
	type noTime struct {
		Value int32 `track:"always"`
	}

	entity, err := Build(tracking.Config{Name: "x", Schema: tracking.Schema{DataStructType: reflect.TypeFor[noTime]()}})

	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	if entity.TimeField != -1 {
		t.Errorf("expected no time field, got %d", entity.TimeField)
	}
}
