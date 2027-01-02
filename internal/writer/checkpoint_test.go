package writer

import (
	"database/sql/driver"
	"errors"
	"regexp"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
)

func (state *dbWriterTestState) expectInsert(args []driver.Value) {
	state.dbMock.ExpectBegin()
	state.dbMock.ExpectPrepare(insertStatement)
	state.dbMock.ExpectExec(insertStatement).WithArgs(args...).WillReturnResult(sqlmock.NewResult(1, 1))
	state.dbMock.ExpectCommit()
}

func (state *dbWriterTestState) insert(t *testing.T, data TestData) {
	t.Helper()
	request := state.createDataInsertRequest(data)
	state.requestCh <- request
	response := <-request.ResponseCh

	if response.Error != nil {
		t.Fatalf("failed to insert data: %v", response.Error)
	}
}

func TestDbWriter_onChangeColumn_isStoredInFullOnceTheCheckpointIntervalHasPassed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := setup(t) // the default checkpoint interval is one hour

		// First row after start: full. Thirty minutes later, unchanged: NULL. Past the hour: full again.
		// Right after that: NULL again, so the checkpoint only repeats once an interval later.
		state.expectInsert(insertArgs)
		state.expectInsert(state.nullifyOnChangeArg(insertArgs2))
		state.expectInsert(insertArgs3)
		state.expectInsert(state.nullifyOnChangeArg(insertArgs3))
		state.expectFullDbClose()

		state.insert(t, testData)
		time.Sleep(30 * time.Minute)
		state.insert(t, testData2)
		time.Sleep(31 * time.Minute)
		state.insert(t, testData3)
		time.Sleep(time.Minute)
		state.insert(t, testData3)
		state.stopDbWriter()

		if err := state.dbMock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDbWriter_onChangeColumn_neverCheckpointsWhenTheIntervalIsNegative(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := setup(t)
		state.dbWriter.config.CheckpointInterval = -1

		state.expectInsert(insertArgs)
		state.expectInsert(state.nullifyOnChangeArg(insertArgs2))
		state.expectFullDbClose()

		state.insert(t, testData)
		time.Sleep(48 * time.Hour)
		state.insert(t, testData2)
		state.stopDbWriter()

		if err := state.dbMock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDbWriter_onChangeColumn_aFailedInsertDoesNotCountAsACheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := setup(t)

		state.expectInsert(insertArgs)
		// Past the interval, the insert is a full row, but it fails, so no checkpoint was written.
		state.dbMock.ExpectBegin()
		state.dbMock.ExpectPrepare(insertStatement)
		state.dbMock.ExpectExec(insertStatement).WithArgs(insertArgs2...).WillReturnError(errors.New("boom"))
		state.dbMock.ExpectRollback()
		// So the next insert is still due a checkpoint, and is full too.
		state.expectInsert(insertArgs3)
		state.expectFullDbClose()

		state.insert(t, testData)
		time.Sleep(61 * time.Minute)

		failing := state.createDataInsertRequest(testData2)
		state.requestCh <- failing

		if response := <-failing.ResponseCh; response.Error == nil {
			t.Fatal("expected the insert to fail")
		}

		state.insert(t, testData3)
		state.stopDbWriter()

		if err := state.dbMock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})
}

var errPermissionDenied = errors.New("permission denied")

var existingTableColumnsQuery = regexp.QuoteMeta(
	"SELECT column_name, data_type, character_maximum_length, is_nullable FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1")

func TestDbWriter_existingTableMissingColumn_addsItAsNullableAndCreatesTheTimeIndex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := setup(t)
		tableColumns := append([]Column{}, columns...)
		tableColumns = append(tableColumns,
			Column{Name: "LastUpdateTime", DataType: DataTypeTimestamp, Nullable: false},
			Column{Name: "Added_Value", DataType: DataTypeInt, Nullable: false})

		state.dbMock.
			ExpectQuery(regexp.QuoteMeta(selectTableCountStatement)).WithArgs("mocktable").
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
		state.dbMock.
			ExpectQuery(existingTableColumnsQuery).WithArgs("mocktable").
			WillReturnRows(sqlmock.NewRows([]string{"column_name", "data_type", "character_maximum_length", "is_nullable"}).
				AddRow("int_value", "integer", nil, "NO").
				AddRow("string_value", "character varying", 255, "YES").
				AddRow("on_change_string_value", "character varying", 255, "YES").
				AddRow("lastupdatetime", "timestamp with time zone", nil, "NO"))
		// The new column has to allow NULL: the rows already in the table cannot have a value for it.
		state.dbMock.
			ExpectExec(regexp.QuoteMeta(`ALTER TABLE "mocktable" ADD COLUMN Added_Value INT;`)).
			WillReturnResult(sqlmock.NewResult(0, 0))
		state.dbMock.
			ExpectExec(regexp.QuoteMeta(`CREATE INDEX IF NOT EXISTS "mocktable_lastupdatetime_idx" ON "mocktable" (LastUpdateTime);`)).
			WillReturnResult(sqlmock.NewResult(0, 0))
		state.dbMock.ExpectClose() // no transaction ran, so only one connection was opened

		request := state.createTableRequest()
		request.TableOperation.Columns = tableColumns
		state.requestCh <- request
		response := <-request.ResponseCh
		state.stopDbWriter()

		if response.Error != nil {
			t.Fatalf("failed to prepare the table: %v", response.Error)
		}

		if err := state.dbMock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDbWriter_newTableWithTimeColumn_createsTheTimeIndex(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := setup(t)
		tableColumns := append([]Column{}, columns...)
		tableColumns = append(tableColumns, Column{Name: "LastUpdateTime", DataType: DataTypeTimestamp})

		state.dbMock.
			ExpectQuery(regexp.QuoteMeta(selectTableCountStatement)).WithArgs("mocktable").
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
		state.dbMock.ExpectExec(`CREATE TABLE "mocktable"`).WillReturnResult(sqlmock.NewResult(0, 0))
		state.dbMock.
			ExpectExec(regexp.QuoteMeta(`CREATE INDEX IF NOT EXISTS "mocktable_lastupdatetime_idx" ON "mocktable" (LastUpdateTime);`)).
			WillReturnResult(sqlmock.NewResult(0, 0))
		state.dbMock.ExpectClose() // no transaction ran, so only one connection was opened

		request := state.createTableRequest()
		request.TableOperation.Columns = tableColumns
		state.requestCh <- request
		response := <-request.ResponseCh
		state.stopDbWriter()

		if response.Error != nil {
			t.Fatalf("failed to create the table: %v", response.Error)
		}

		if err := state.dbMock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDbWriter_timeIndexFailure_isLoggedAndDoesNotFailTheTable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := setup(t)
		tableColumns := append([]Column{}, columns...)
		tableColumns = append(tableColumns, Column{Name: "LastUpdateTime", DataType: DataTypeTimestamp})

		state.dbMock.
			ExpectQuery(regexp.QuoteMeta(selectTableCountStatement)).WithArgs("mocktable").
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
		state.dbMock.ExpectExec(`CREATE TABLE "mocktable"`).WillReturnResult(sqlmock.NewResult(0, 0))
		state.dbMock.ExpectExec("CREATE INDEX").WillReturnError(errPermissionDenied)
		state.dbMock.ExpectClose() // no transaction ran, so only one connection was opened

		request := state.createTableRequest()
		request.TableOperation.Columns = tableColumns
		state.requestCh <- request
		response := <-request.ResponseCh
		state.stopDbWriter()

		if response.Error != nil {
			t.Fatalf("an index failure must not fail the table: %v", response.Error)
		}
	})
}

func TestDbWriter_quotesTheWholeEntityName(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		state := setup(t)
		request := state.createTableRequest()
		request.TableOperation.Name = `Pat's "Office"`
		request.TableOperation.Columns = []Column{{Name: "LastUpdateTime", DataType: DataTypeTimestamp}}

		state.dbMock.ExpectQuery(regexp.QuoteMeta(selectTableCountStatement)).
			WithArgs(`pat's "office"`).
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
		state.dbMock.ExpectExec(regexp.QuoteMeta(`CREATE TABLE "pat's ""office""" (`)).
			WillReturnResult(sqlmock.NewResult(0, 0))
		state.dbMock.ExpectExec(regexp.QuoteMeta(
			`CREATE INDEX IF NOT EXISTS "pat's ""office""_lastupdatetime_idx" ON "pat's ""office""" (LastUpdateTime);`)).
			WillReturnResult(sqlmock.NewResult(0, 0))
		state.dbMock.ExpectClose()

		state.requestCh <- request
		response := <-request.ResponseCh
		state.stopDbWriter()
		if response.Error != nil {
			t.Fatal(response.Error)
		}
		if got, want := response.Context.insertStatement, `INSERT INTO "pat's ""office""" (LastUpdateTime) VALUES ($1);`; got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
		if err := state.dbMock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})
}
