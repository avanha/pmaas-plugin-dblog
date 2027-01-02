package reader

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/avanha/pmaas-plugin-dblog/internal/schema"
	"github.com/avanha/pmaas-spi/tracking"
	"github.com/lib/pq"
)

type thermostat struct {
	Status         string    `track:"always,maxLength=10"`
	Temperature    float32   `track:"always"`
	Setpoint       float32   `track:"onchange"`
	Addresses      []string  `track:"onchange,dataType=varchar"`
	LastUpdateTime time.Time `track:"always"`
}

var (
	t0 = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	t1 = t0.Add(5 * time.Minute)
	t2 = t0.Add(10 * time.Minute)
)

func newTestReader(t *testing.T, restore tracking.RestoreFunc) (*Reader, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))

	if err != nil {
		t.Fatal(err)
	}

	entity, err := schema.Build(tracking.Config{
		Name:   "Thermo",
		Schema: tracking.Schema{DataStructType: reflect.TypeFor[thermostat](), RestoreFn: restore},
	})

	if err != nil {
		t.Fatal(err)
	}

	r, err := New(db, Postgres{}, entity, Options{})

	if err != nil {
		t.Fatal(err)
	}

	r.now = func() time.Time { return t2 }

	return r, mock
}

func TestAsOfQuery_WithoutOnChangeFieldsOnlyBindsTheSampleTime(t *testing.T) {
	r, _ := newTestReader(t, nil)
	entity := r.entity.Restricted(map[string]bool{"temperature": true, "lastupdatetime": true})
	query, args := asOfQuery(Postgres{}, entity, t2, t2.Add(-time.Hour))

	if strings.Contains(query, "$2") || len(args) != 1 || args[0] != t2 {
		t.Fatalf("expected only the sample time, got %s with %v", query, args)
	}
}

func TestAsOfQuery_FillsOnChangeColumnsFromTheNewestRowThatHasOne(t *testing.T) {
	r, _ := newTestReader(t, nil)
	query, args := asOfQuery(Postgres{}, r.entity, t2, t2.Add(-time.Hour))

	expected := `SELECT r."status", r."temperature", ` +
		`COALESCE(r."setpoint", (SELECT "setpoint" FROM "thermo" WHERE "setpoint" IS NOT NULL AND "lastupdatetime" <= $1 AND "lastupdatetime" >= $2 ORDER BY "lastupdatetime" DESC, "id" DESC LIMIT 1)), ` +
		`COALESCE(r."addresses", (SELECT "addresses" FROM "thermo" WHERE "addresses" IS NOT NULL AND "lastupdatetime" <= $1 AND "lastupdatetime" >= $2 ORDER BY "lastupdatetime" DESC, "id" DESC LIMIT 1)), ` +
		`r."lastupdatetime" FROM (SELECT * FROM "thermo" WHERE "lastupdatetime" <= $1 ORDER BY "lastupdatetime" DESC, "id" DESC LIMIT 1) r`

	if query != expected {
		t.Fatalf("unexpected query:\n%s\nwanted:\n%s", query, expected)
	}

	if len(args) != 2 {
		t.Fatalf("expected 2 args, got %v", args)
	}
}

func TestBucketQuery_GroupsByTheBucketAndAggregatesEachField(t *testing.T) {
	r, _ := newTestReader(t, nil)
	temperature, _ := r.entity.Lookup("Temperature")
	setpoint, _ := r.entity.Lookup("Setpoint")

	query, args := bucketQuery(Postgres{}, r.entity, []*schema.Field{temperature, setpoint},
		[]tracking.Aggregate{tracking.AggregateAvg, tracking.AggregateLast},
		tracking.Bucket{Width: time.Hour}, t0, t2, false)

	for _, part := range []string{
		`to_timestamp(floor(extract(epoch from "lastupdatetime") / $3::float8) * $3::float8)`,
		`(avg("temperature"))::float8`,
		`(array_agg("setpoint" ORDER BY "lastupdatetime" DESC, "id" DESC) FILTER (WHERE "setpoint" IS NOT NULL))[1]`,
		`GROUP BY 1 ORDER BY 1`,
	} {
		if !strings.Contains(query, part) {
			t.Errorf("query is missing %s:\n%s", part, query)
		}
	}

	if len(args) != 3 || args[2] != float64(3600) {
		t.Fatalf("expected the width in seconds as the third arg, got %v", args)
	}
}

func TestSampleAsOf_ReturnsTheEntitysOwnStruct(t *testing.T) {
	r, mock := newTestReader(t, nil)
	mock.ExpectQuery(`FROM \(SELECT \* FROM "thermo"`).
		WillReturnRows(sqlmock.NewRows([]string{"a", "b", "c", "d", "e"}).
			AddRow("HEATING", 19.5, 21.0, nil, t2))

	result := r.SampleAsOf(context.Background(), t2)

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	data, ok := result.Result.Data.(thermostat)

	if !ok {
		t.Fatalf("expected a thermostat, got %T", result.Result.Data)
	}

	if data.Status != "HEATING" || data.Temperature != 19.5 || data.Setpoint != 21 || !data.LastUpdateTime.Equal(t2) {
		t.Errorf("unexpected data %+v", data)
	}

	if !result.Result.LastUpdateTime.Equal(t2) {
		t.Errorf("unexpected sample time %v", result.Result.LastUpdateTime)
	}
}

func TestSampleAsOf_RunsTheRestoreHookWithTheRawRow(t *testing.T) {
	r, mock := newTestReader(t, func(sample *any, row map[string]any) error {
		data := (*sample).(thermostat)
		data.Addresses = []string{row["Addresses"].(string)}
		*sample = data

		return nil
	})
	mock.ExpectQuery(`FROM \(SELECT \* FROM "thermo"`).
		WillReturnRows(sqlmock.NewRows([]string{"a", "b", "c", "d", "e"}).
			AddRow("OFF", 18.0, 20.0, []byte("10.0.0.1"), t2))

	result := r.SampleAsOf(context.Background(), t2)

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	if got := result.Result.Data.(thermostat).Addresses; !reflect.DeepEqual(got, []string{"10.0.0.1"}) {
		t.Errorf("hook result not used: %v", got)
	}
}

func TestSampleAsOf_NoRowIsErrNoData(t *testing.T) {
	r, mock := newTestReader(t, nil)
	mock.ExpectQuery(`SELECT`).WillReturnRows(sqlmock.NewRows([]string{"a", "b", "c", "d", "e"}))

	if result := r.SampleAsOf(context.Background(), t2); !errors.Is(result.Error, tracking.ErrNoData) {
		t.Fatalf("expected ErrNoData, got %v", result.Error)
	}
}

func TestGetMostRecentSample_IsTheSampleAsOfNow(t *testing.T) {
	r, mock := newTestReader(t, nil)
	mock.ExpectQuery(`SELECT`).WithArgs(t2, t2.Add(-DefaultLookback)).
		WillReturnRows(sqlmock.NewRows([]string{"a", "b", "c", "d", "e"}).AddRow("OFF", 1.0, nil, nil, t2))

	if result := r.GetMostRecentSample(); result.Error != nil {
		t.Fatal(result.Error)
	}
}

func TestSamples_CarriesOnChangeValuesForwardFromTheBaselineAndDropsRepeatedTimes(t *testing.T) {
	r, mock := newTestReader(t, nil)
	mock.ExpectQuery(`^SELECT \(SELECT "setpoint"`).
		WillReturnRows(sqlmock.NewRows([]string{"s", "a"}).AddRow(20.0, "x"))
	// Columns: time, then all fields. Row 2 has no setpoint (unchanged), row 3 repeats row 2's time.
	mock.ExpectQuery(`ORDER BY "lastupdatetime", "id" LIMIT`).
		WillReturnRows(sqlmock.NewRows([]string{"t", "a", "b", "c", "d", "e"}).
			AddRow(t0, "OFF", 18.0, nil, nil, t0).
			AddRow(t1, "HEATING", 18.5, 22.0, nil, t1).
			AddRow(t1, "HEATING", 18.5, nil, nil, t1).
			AddRow(t2, "HEATING", 19.0, nil, nil, t2))

	result := r.Samples(context.Background(), t0, t2, 0)

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	setpoints := []float32{}

	for _, sample := range result.Result {
		setpoints = append(setpoints, sample.Data.(thermostat).Setpoint)
	}

	if !reflect.DeepEqual(setpoints, []float32{20, 22, 22}) {
		t.Fatalf("expected carried setpoints [20 22 22], got %v", setpoints)
	}
}

func TestSamples_MoreRowsThanTheLimitIsAnError(t *testing.T) {
	r, mock := newTestReader(t, nil)
	mock.ExpectQuery(`^SELECT \(SELECT`).WillReturnRows(sqlmock.NewRows([]string{"s", "a"}).AddRow(nil, nil))
	mock.ExpectQuery(`LIMIT`).
		WillReturnRows(sqlmock.NewRows([]string{"t", "a", "b", "c", "d", "e"}).
			AddRow(t0, "OFF", 18.0, nil, nil, t0).
			AddRow(t1, "OFF", 18.0, nil, nil, t1))

	result := r.Samples(context.Background(), t0, t2, 1)

	if !errors.Is(result.Error, tracking.ErrTooManyRows) {
		t.Fatalf("expected ErrTooManyRows, got %v", result.Error)
	}
}

func TestRange_RawReturnsColumnsAlignedOnTheRowTimes(t *testing.T) {
	r, mock := newTestReader(t, nil)
	mock.ExpectQuery(`^SELECT \(SELECT "setpoint"`).WillReturnRows(sqlmock.NewRows([]string{"s"}).AddRow(20.0))
	mock.ExpectQuery(`LIMIT`).
		WillReturnRows(sqlmock.NewRows([]string{"t", "temperature", "setpoint"}).
			AddRow(t0, 18.0, nil).
			AddRow(t1, 18.5, 22.0))

	result := r.Range(context.Background(), tracking.RangeQuery{
		From: t0, To: t2,
		Fields: []tracking.SeriesField{{Field: "Temperature"}, {Field: "Setpoint"}},
	})

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	series := result.Result

	if len(series.Times) != 2 || !series.Times[1].Equal(t1) {
		t.Fatalf("unexpected times %v", series.Times)
	}

	if !reflect.DeepEqual(series.Columns[1].Values, []any{20.0, 22.0}) {
		t.Errorf("setpoint should be carried then changed, got %v", series.Columns[1].Values)
	}

	if series.Truncated {
		t.Error("unexpected truncation")
	}
}

func TestRange_BucketedFillsEmptyBucketsWithNullAndCarriesOnChangeValues(t *testing.T) {
	r, mock := newTestReader(t, nil)
	from := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	to := from.Add(3*time.Hour + 30*time.Minute)

	mock.ExpectQuery(`^SELECT \(SELECT "setpoint"`).WillReturnRows(sqlmock.NewRows([]string{"s"}).AddRow(20.0))
	// Buckets: 12:00 has rows (setpoint unchanged), 13:00 has none, 14:00 has rows with a change, 15:00 has none.
	mock.ExpectQuery(`GROUP BY 1 ORDER BY 1`).
		WillReturnRows(sqlmock.NewRows([]string{"b", "n", "avg", "setpoint"}).
			AddRow(from, 12, 18.0, nil).
			AddRow(from.Add(2*time.Hour), 12, 19.0, 22.0))

	result := r.Range(context.Background(), tracking.RangeQuery{
		From: from, To: to,
		Fields: []tracking.SeriesField{
			{Field: "Temperature", Aggregate: tracking.AggregateAvg},
			{Field: "Setpoint", Aggregate: tracking.AggregateLast},
		},
		Bucket: tracking.Bucket{Width: time.Hour},
	})

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	series := result.Result

	if len(series.Times) != 4 {
		t.Fatalf("expected 4 buckets, got %v", series.Times)
	}

	if !reflect.DeepEqual(series.Columns[0].Values, []any{18.0, nil, 19.0, nil}) {
		t.Errorf("empty buckets must be null, got %v", series.Columns[0].Values)
	}

	if !reflect.DeepEqual(series.Columns[1].Values, []any{20.0, nil, 22.0, nil}) {
		t.Errorf("setpoint carry-forward wrong, got %v", series.Columns[1].Values)
	}
}

func TestRange_RejectsAnUnknownFieldAndAnAggregateThatDoesNotFit(t *testing.T) {
	r, _ := newTestReader(t, nil)
	bucket := tracking.Bucket{Width: time.Hour}

	cases := []tracking.RangeQuery{
		{From: t0, Fields: []tracking.SeriesField{{Field: "Nope"}}},
		{From: t0, Fields: nil},
		{From: t0, Bucket: bucket, Fields: []tracking.SeriesField{{Field: "Status", Aggregate: tracking.AggregateAvg}}},
		{From: t0, Bucket: bucket, Fields: []tracking.SeriesField{{Field: "Setpoint", Aggregate: tracking.AggregateAvg}}},
	}

	for i, query := range cases {
		if result := r.Range(context.Background(), query); result.Error == nil {
			t.Errorf("case %d: expected an error", i)
		}
	}
}

func TestBucketStarts_CalendarDaysFollowTheZoneAcrossAClockChange(t *testing.T) {
	// US clocks went back on 2026-11-01, so that Eastern day is 25 hours long.
	from := time.Date(2026, 10, 31, 12, 0, 0, 0, time.UTC)
	to := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)

	starts, truncated, err := bucketStarts(tracking.Bucket{CalendarDay: true, TimeZone: "America/New_York"}, from, to, 100)

	if err != nil || truncated {
		t.Fatalf("unexpected result: %v %v", truncated, err)
	}

	if len(starts) != 3 {
		t.Fatalf("expected 3 days, got %v", starts)
	}

	if got := starts[2].Sub(starts[1]); got != 25*time.Hour {
		t.Errorf("expected the clock-change day to be 25h, got %v", got)
	}

	if _, _, err := bucketStarts(tracking.Bucket{CalendarDay: true, TimeZone: "Local"}, from, to, 100); err == nil {
		t.Error("the zone name Local must be rejected")
	}
}

func TestBucketStarts_FixedBucketsAlignToTheEpochAndRespectTheLimit(t *testing.T) {
	from := time.Date(2026, 12, 1, 12, 7, 0, 0, time.UTC)
	to := from.Add(time.Hour)

	starts, truncated, _ := bucketStarts(tracking.Bucket{Width: 15 * time.Minute}, from, to, 100)

	if !starts[0].Equal(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)) || len(starts) != 5 || truncated {
		t.Errorf("unexpected buckets %v truncated=%v", starts, truncated)
	}

	starts, truncated, _ = bucketStarts(tracking.Bucket{Width: 15 * time.Minute}, from, to, 2)

	if len(starts) != 2 || !truncated {
		t.Errorf("expected the limit to truncate, got %d %v", len(starts), truncated)
	}
}

func TestTransitions_ReturnsTheStartValueAndTheChanges(t *testing.T) {
	r, mock := newTestReader(t, nil)
	mock.ExpectQuery(`^SELECT \(SELECT "status"`).WillReturnRows(sqlmock.NewRows([]string{"s"}).AddRow("OFF"))
	mock.ExpectQuery(`LAG\("status"\)`).
		WillReturnRows(sqlmock.NewRows([]string{"t", "v"}).AddRow(t1, "HEATING").AddRow(t2, "OFF"))

	result := r.Transitions(context.Background(), tracking.TransitionsQuery{From: t0, To: t2, Field: "Status"})

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	if result.Result.Start != "OFF" || len(result.Result.Items) != 2 || result.Result.Items[0].Value != "HEATING" {
		t.Errorf("unexpected transitions %+v", result.Result)
	}
}

func TestNew_RequiresATimeField(t *testing.T) {
	type noTime struct {
		Value int32 `track:"always"`
	}

	entity, _ := schema.Build(tracking.Config{Name: "x", Schema: tracking.Schema{DataStructType: reflect.TypeFor[noTime]()}})

	if _, err := New(nil, Postgres{}, entity, Options{}); err == nil {
		t.Fatal("an entity without LastUpdateTime has no history to read")
	}
}

func TestPairRuns_AttachesStopsToStartsAndDropsAStopWithNoStart(t *testing.T) {
	at := func(minutes int) time.Time { return t0.Add(time.Duration(minutes) * time.Minute) }

	runs := pairRuns([]runEvent{
		{id: "orphan", kind: "stop", at: at(-5)},
		{id: "a", kind: "start", at: at(0)},
		{id: "a", kind: "stop", at: at(10)},
		{id: "b", kind: "start", at: at(20)}, // never stopped cleanly
		{id: "c", kind: "start", at: at(30)},
	})

	if len(runs) != 3 {
		t.Fatalf("expected 3 runs, got %+v", runs)
	}

	if !runs[0].Stop.Equal(at(10)) || !runs[1].Stop.IsZero() || !runs[2].Stop.IsZero() {
		t.Errorf("only run a stopped cleanly: %+v", runs)
	}
}

func TestOverlapping_AnUnstoppedRunEndedAtTheStartOfTheNextOne(t *testing.T) {
	at := func(minutes int) time.Time { return t0.Add(time.Duration(minutes) * time.Minute) }
	runs := []tracking.Run{
		{Start: at(0), Stop: at(10)},
		{Start: at(20)}, // ended by the start of the next
		{Start: at(40)}, // still going
	}

	got := overlapping(runs, at(25), at(50))

	if len(got) != 2 || !got[0].Start.Equal(at(20)) || !got[1].Start.Equal(at(40)) {
		t.Errorf("expected the runs from 20 and 40, got %+v", got)
	}

	if got := overlapping(runs, at(11), at(15)); len(got) != 0 {
		t.Errorf("nothing was running between the first stop and the second start, got %+v", got)
	}

	if got := overlapping(runs, at(0), at(5)); len(got) != 1 {
		t.Errorf("only the first run was going, got %+v", got)
	}
}

func TestRuns_ReadsTheRowsPairsThemAndTreatsAMissingTableAsNoData(t *testing.T) {
	r, mock := newTestReader(t, nil)
	mock.ExpectQuery(`FROM "pmaas_run"`).
		WillReturnRows(sqlmock.NewRows([]string{"runid", "event", "eventtime"}).
			AddRow("a", "start", t0).
			AddRow("a", "stop", t1).
			AddRow("b", "start", t2))

	result := r.Runs(context.Background(), t0, t2.Add(time.Hour))

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	if len(result.Result) != 2 || !result.Result[0].Stop.Equal(t1) || !result.Result[1].Stop.IsZero() {
		t.Errorf("unexpected runs %+v", result.Result)
	}

	mock.ExpectQuery(`FROM "pmaas_run"`).WillReturnError(&pq.Error{Code: "42P01"})

	if result := r.Runs(context.Background(), t0, t2); !errors.Is(result.Error, tracking.ErrNoData) {
		t.Errorf("a table that does not exist yet means no data, got %v", result.Error)
	}
}

func TestQuery_RestoreQueriesWaitForAPlaceAndGiveItBack(t *testing.T) {
	r, mock := newTestReader(t, nil)
	r.options.Limiter = NewLimiter(1, 1)

	for range 3 {
		mock.ExpectQuery(`SELECT`).WillReturnRows(sqlmock.NewRows([]string{"a", "b", "c", "d", "e"}))
	}

	ctx := tracking.WithRestore(context.Background())

	for range 3 {
		// Each call must give its place back, or the second would wait for ever.
		timeout, cancel := context.WithTimeout(ctx, time.Second)
		result := r.SampleAsOf(timeout, t2)
		cancel()

		if !errors.Is(result.Error, tracking.ErrNoData) {
			t.Fatalf("expected ErrNoData, got %v", result.Error)
		}
	}
}

// newRecordingReader is a reader whose queries are recorded, matched by containing the expected text.
func newRecordingReader(t *testing.T) (*Reader, sqlmock.Sqlmock, *[]string) {
	t.Helper()
	var queries []string
	matcher := sqlmock.QueryMatcherFunc(func(expected, actual string) error {
		queries = append(queries, actual)

		if !strings.Contains(actual, expected) {
			return errors.New("query " + actual + " does not contain " + expected)
		}

		return nil
	})
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(matcher))

	if err != nil {
		t.Fatal(err)
	}

	entity, err := schema.Build(tracking.Config{Name: "Thermo", Schema: tracking.Schema{DataStructType: reflect.TypeFor[thermostat]()}})

	if err != nil {
		t.Fatal(err)
	}

	r, err := New(db, Postgres{}, entity, Options{})

	if err != nil {
		t.Fatal(err)
	}

	r.now = func() time.Time { return t2 }

	return r, mock, &queries
}

var missingColumn = &pq.Error{Code: "42703", Message: "column r.setpoint does not exist"}

// expectColumns expects the question of what columns the table has, answered with all but the given ones.
func expectColumns(mock sqlmock.Sqlmock, without ...string) {
	rows := sqlmock.NewRows([]string{"column_name"})

	for _, name := range []string{"status", "temperature", "setpoint", "addresses", "lastupdatetime"} {
		if !slicesContains(without, name) {
			rows.AddRow(name)
		}
	}

	mock.ExpectQuery("information_schema.columns").WillReturnRows(rows)
}

func slicesContains(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}

	return false
}

func TestSampleAsOf_AColumnTheTableDoesNotHaveYetIsLeftOutAndTheRestIsRead(t *testing.T) {
	r, mock, queries := newRecordingReader(t)
	mock.ExpectQuery("setpoint").WillReturnError(missingColumn)
	expectColumns(mock, "setpoint")
	mock.ExpectQuery("FROM").WillReturnRows(sqlmock.NewRows([]string{"a", "b", "c", "d"}).
		AddRow("HEATING", 19.5, nil, t2))

	result := r.SampleAsOf(context.Background(), t2)

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	data := result.Result.Data.(thermostat)

	if data.Status != "HEATING" || data.Temperature != 19.5 || data.Setpoint != 0 || !data.LastUpdateTime.Equal(t2) {
		t.Errorf("the columns that exist must be read and the one that does not left at zero: %+v", data)
	}

	if !result.Result.LastUpdateTime.Equal(t2) {
		t.Errorf("unexpected sample time %v", result.Result.LastUpdateTime)
	}

	last := (*queries)[len(*queries)-1]

	if strings.Contains(last, "setpoint") || !strings.Contains(last, "temperature") {
		t.Errorf("the second query must ask only for the columns the table has: %s", last)
	}
}

func TestSampleAsOf_ReaderRemembersMissingColumnsForAWhileThenTriesTheFullEntityAgain(t *testing.T) {
	r, mock, queries := newRecordingReader(t)
	mock.ExpectQuery("setpoint").WillReturnError(missingColumn)
	expectColumns(mock, "setpoint")
	mock.ExpectQuery("FROM").WillReturnRows(sqlmock.NewRows([]string{"a", "b", "c", "d"}).AddRow("A", 1.0, nil, t2))
	// The second read goes straight to the restricted entity: no failing query, no question about the columns.
	mock.ExpectQuery("FROM").WillReturnRows(sqlmock.NewRows([]string{"a", "b", "c", "d"}).AddRow("B", 2.0, nil, t2))
	// After the recheck interval the full entity is asked for again, and now the table has the column.
	mock.ExpectQuery("setpoint").WillReturnRows(sqlmock.NewRows([]string{"a", "b", "c", "d", "e"}).
		AddRow("C", 3.0, 22.0, nil, t2))

	r.SampleAsOf(context.Background(), t2)
	second := r.SampleAsOf(context.Background(), t2)

	if second.Error != nil || second.Result.Data.(thermostat).Status != "B" {
		t.Fatalf("unexpected second result %+v", second)
	}

	if strings.Contains((*queries)[len(*queries)-1], "setpoint") {
		t.Error("the remembered columns must be used without asking for the missing one again")
	}

	r.now = func() time.Time { return t2.Add(columnRecheckInterval + time.Second) }
	third := r.SampleAsOf(context.Background(), t2)

	if third.Error != nil || third.Result.Data.(thermostat).Setpoint != 22 {
		t.Fatalf("after the interval the full entity must be read again: %+v", third)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

func TestSamples_ColumnsTheTableLacksAreLeftOutOfTheCarryForwardToo(t *testing.T) {
	r, mock, _ := newRecordingReader(t)
	mock.ExpectQuery("setpoint").WillReturnError(missingColumn)
	expectColumns(mock, "setpoint")
	// Baseline of the onchange columns that exist (addresses), then the rows.
	mock.ExpectQuery("addresses").WillReturnRows(sqlmock.NewRows([]string{"addresses"}).AddRow("10.0.0.1"))
	mock.ExpectQuery("ORDER BY").WillReturnRows(sqlmock.NewRows([]string{"t", "a", "b", "c", "d"}).
		AddRow(t1, "OFF", 18.0, nil, t1))

	result := r.Samples(context.Background(), t0, t2, 100)

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	if len(result.Result) != 1 || result.Result[0].Data.(thermostat).Status != "OFF" {
		t.Errorf("unexpected samples %+v", result.Result)
	}
}

func TestTheReader_ATableWithNoneOfTheColumnsOrNoTimeColumnHasNoData(t *testing.T) {
	for name, without := range map[string][]string{
		"no columns":  {"status", "temperature", "setpoint", "addresses", "lastupdatetime"},
		"no time col": {"lastupdatetime"},
	} {
		r, mock, _ := newRecordingReader(t)
		mock.ExpectQuery("FROM").WillReturnError(missingColumn)
		expectColumns(mock, without...)

		if result := r.SampleAsOf(context.Background(), t2); !errors.Is(result.Error, tracking.ErrNoData) {
			t.Errorf("%s: expected ErrNoData, got %v", name, result.Error)
		}
	}
}

func TestTheReader_AFieldThatIsNotInTheTableYetIsNoDataButOneThatDoesNotExistIsAnError(t *testing.T) {
	r, mock, _ := newRecordingReader(t)
	mock.ExpectQuery("setpoint").WillReturnError(missingColumn)
	expectColumns(mock, "setpoint")

	result := r.Transitions(context.Background(), tracking.TransitionsQuery{From: t0, To: t2, Field: "Setpoint"})

	if !errors.Is(result.Error, tracking.ErrNoData) {
		t.Errorf("a declared field the table lacks is no data, got %v", result.Error)
	}

	// The columns are remembered now, so this one needs no query to be answered.
	result = r.Transitions(context.Background(), tracking.TransitionsQuery{From: t0, To: t2, Field: "Nonsense"})

	if result.Error == nil || errors.Is(result.Error, tracking.ErrNoData) {
		t.Errorf("a field that is not declared is a mistake, got %v", result.Error)
	}

	rangeResult := r.Range(context.Background(), tracking.RangeQuery{From: t0, To: t2,
		Fields: []tracking.SeriesField{{Field: "Setpoint"}}})

	if !errors.Is(rangeResult.Error, tracking.ErrNoData) {
		t.Errorf("a range of a field the table lacks is no data, got %v", rangeResult.Error)
	}
}

func TestTheReader_OtherErrorsDoNotTriggerAColumnLookup(t *testing.T) {
	r, mock, _ := newRecordingReader(t)
	mock.ExpectQuery("FROM").WillReturnError(errors.New("connection refused"))

	if result := r.SampleAsOf(context.Background(), t2); result.Error == nil {
		t.Fatal("expected the error")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

func TestTheReader_AFailedColumnLookupReturnsTheOriginalError(t *testing.T) {
	r, mock, _ := newRecordingReader(t)
	mock.ExpectQuery("FROM").WillReturnError(missingColumn)
	mock.ExpectQuery("information_schema.columns").WillReturnError(errors.New("connection reset"))

	result := r.SampleAsOf(context.Background(), t2)

	if !errors.Is(result.Error, missingColumn) {
		t.Errorf("expected the missing column error, got %v", result.Error)
	}
}

func TestSampleAsOf_TimesAreInTheZoneOfTheServerNotOfTheDatabaseSession(t *testing.T) {
	saved := time.Local
	time.Local = time.FixedZone("MST", -7*60*60)
	defer func() { time.Local = saved }()

	r, mock := newTestReader(t, nil)
	stored := time.Date(2026, 12, 27, 18, 18, 52, 0, time.UTC)
	mock.ExpectQuery(`SELECT`).WillReturnRows(sqlmock.NewRows([]string{"a", "b", "c", "d", "e"}).
		AddRow("OFF", 18.0, 20.0, nil, stored))

	result := r.SampleAsOf(context.Background(), t2)

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	got := result.Result.Data.(thermostat).LastUpdateTime

	if !got.Equal(stored) {
		t.Fatalf("the instant must not change: %v", got)
	}

	if got.Location() != time.Local || got.Format("3:04:05 PM") != "11:18:52 AM" {
		t.Errorf("expected the time in the server's zone, got %v", got)
	}

	if result.Result.LastUpdateTime.Location() != time.Local {
		t.Errorf("the sample time must be in the server's zone too, got %v", result.Result.LastUpdateTime)
	}
}

// rawRows answers a raw range query with the given row times.
func rawRangeOf(t *testing.T, limit int, times ...time.Time) tracking.Series {
	t.Helper()

	r, mock := newTestReader(t, nil)
	rows := sqlmock.NewRows([]string{"t", "temperature"})

	for _, rowTime := range times {
		rows.AddRow(rowTime, 18.0)
	}

	mock.ExpectQuery(`LIMIT`).WillReturnRows(rows)

	result := r.Range(context.Background(), tracking.RangeQuery{
		From: t0, To: t2, Limit: limit, Fields: []tracking.SeriesField{{Field: "Temperature"}},
	})

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	return result.Result
}

func TestRange_RawIsTruncatedOnlyWhenThereAreMoreRowsThanTheLimit(t *testing.T) {
	// The query asks for limit+1 rows: exactly the limit means nothing was cut off.
	if series := rawRangeOf(t, 3, t0, t0.Add(1*time.Minute), t0.Add(2*time.Minute)); series.Truncated || len(series.Times) != 3 {
		t.Errorf("exactly the limit: %d rows, truncated %v", len(series.Times), series.Truncated)
	}

	if series := rawRangeOf(t, 3, t0, t0.Add(1*time.Minute), t0.Add(2*time.Minute), t0.Add(3*time.Minute)); !series.Truncated || len(series.Times) != 3 {
		t.Errorf("one over: %d rows, truncated %v", len(series.Times), series.Truncated)
	}
}

// A row that repeats the time of the one before it is skipped, but it was still fetched: a range whose extra row is such a repeat
// was cut off all the same, and must say so, or a caller shows the first rows as if they were the whole range.
func TestRange_RawIsTruncatedWhenRowsThatRepeatATimeUseUpTheExtraRow(t *testing.T) {
	series := rawRangeOf(t, 3, t0, t0.Add(1*time.Minute), t0.Add(1*time.Minute), t0.Add(2*time.Minute))

	if len(series.Times) != 3 {
		t.Fatalf("the repeat is skipped, got %d rows", len(series.Times))
	}

	if !series.Truncated {
		t.Error("four rows were fetched for a limit of three, which is a truncation")
	}
}

// carryingReader is a reader for an entity whose values are carried forward for 75 minutes after their row.
func carryingReader(t *testing.T) (*Reader, sqlmock.Sqlmock) {
	t.Helper()

	r, mock := newTestReader(t, nil)
	r.options.CarryForwardLimit = 75 * time.Minute

	return r, mock
}

func hourOf(minutes int) time.Time { return t0.Add(time.Duration(minutes) * time.Minute) }

func TestRange_BucketedCarriesTheLastValueForwardAcrossBucketsWithNoRowUntilItIsTooOld(t *testing.T) {
	r, mock := carryingReader(t)

	mock.ExpectQuery(`^SELECT \(SELECT "setpoint"`).WillReturnRows(sqlmock.NewRows([]string{"s"}).AddRow(20.0))
	// The row the range starts carrying forward: at 11:30, with a temperature and no change of the setpoint.
	mock.ExpectQuery(`^SELECT "lastupdatetime", "temperature", "setpoint" FROM "thermo" WHERE "lastupdatetime" < \$1 AND "lastupdatetime" >= \$2`).
		WillReturnRows(sqlmock.NewRows([]string{"t", "temperature", "setpoint"}).AddRow(hourOf(-30), 17.0, nil))
	// Eight buckets of 15 minutes from 12:00, and the only row of them is in the second, at 12:20.
	mock.ExpectQuery(`max\("lastupdatetime"\).*GROUP BY 1 ORDER BY 1`).
		WillReturnRows(sqlmock.NewRows([]string{"b", "n", "last", "avg", "setpoint"}).AddRow(hourOf(15), 1, hourOf(20), 18.0, nil))

	result := r.Range(context.Background(), tracking.RangeQuery{
		From: t0, To: hourOf(105),
		Fields: []tracking.SeriesField{
			{Field: "Temperature", Aggregate: tracking.AggregateAvg},
			{Field: "Setpoint", Aggregate: tracking.AggregateLast},
		},
		Bucket: tracking.Bucket{Width: 15 * time.Minute},
	})

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	series := result.Result

	if len(series.Times) != 8 {
		t.Fatalf("expected 8 buckets, got %v", series.Times)
	}

	// 12:00 holds the 11:30 row's 17. From 12:20 the value is 18: at 13:30 it is 70 minutes old, and at 13:45 it is 85, too old.
	if want := []any{17.0, 18.0, 18.0, 18.0, 18.0, 18.0, 18.0, nil}; !reflect.DeepEqual(series.Columns[0].Values, want) {
		t.Errorf("temperature: %v", series.Columns[0].Values)
	}

	// A setpoint that is stored only when it changes holds since the newest row of any kind, so it is carried from there.
	if want := []any{20.0, 20.0, 20.0, 20.0, 20.0, 20.0, 20.0, nil}; !reflect.DeepEqual(series.Columns[1].Values, want) {
		t.Errorf("setpoint: %v", series.Columns[1].Values)
	}
}

func TestRange_BucketedCarriesNothingBeforeTheFirstRowAndNothingThatIsNotAValue(t *testing.T) {
	r, mock := carryingReader(t)

	// No row in the 75 minutes before the range.
	mock.ExpectQuery(`^SELECT "lastupdatetime", "temperature" FROM`).WillReturnRows(sqlmock.NewRows([]string{"t", "temperature"}))
	mock.ExpectQuery(`GROUP BY 1 ORDER BY 1`).
		WillReturnRows(sqlmock.NewRows([]string{"b", "n", "last", "count"}).AddRow(hourOf(30), 4, hourOf(40), 4))

	result := r.Range(context.Background(), tracking.RangeQuery{
		From: t0, To: hourOf(60),
		Fields: []tracking.SeriesField{{Field: "Temperature", Aggregate: tracking.AggregateCount}},
		Bucket: tracking.Bucket{Width: 30 * time.Minute},
	})

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	// The count of the rows of a bucket with none is not the count of the one before.
	if want := []any{nil, int64(4), nil}; !reflect.DeepEqual(result.Result.Columns[0].Values, want) {
		t.Errorf("only the bucket with rows has a count: %v", result.Result.Columns[0].Values)
	}
}

func TestRange_BucketedWithNoCarryForwardLimitIsAsItWas(t *testing.T) {
	r, mock := newTestReader(t, nil)

	// No lookup of a row before the range, and no time column in the buckets.
	mock.ExpectQuery(`GROUP BY 1 ORDER BY 1`).
		WillReturnRows(sqlmock.NewRows([]string{"b", "n", "avg"}).AddRow(hourOf(30), 3, 18.0))

	result := r.Range(context.Background(), tracking.RangeQuery{
		From: t0, To: hourOf(60),
		Fields: []tracking.SeriesField{{Field: "Temperature", Aggregate: tracking.AggregateAvg}},
		Bucket: tracking.Bucket{Width: 30 * time.Minute},
	})

	if result.Error != nil {
		t.Fatal(result.Error)
	}

	if want := []any{nil, 18.0, nil}; !reflect.DeepEqual(result.Result.Columns[0].Values, want) {
		t.Errorf("an empty bucket is empty: %v", result.Result.Columns[0].Values)
	}
}
