package writer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/config"
	"github.com/avanha/pmaas-plugin-dblog/internal/common"
	"github.com/lib/pq"

	commonslices "github.com/avanha/pmaas-common/slices"
)

const allowNotNull = true
const disallowNotNull = false

// TimeColumnName is the column that holds the time of a row, and is indexed.
const TimeColumnName = "LastUpdateTime"

type DbWriter struct {
	log                     *slog.Logger
	ctx                     context.Context
	config                  config.PluginConfig
	connectionFactoryFn     func() (*sql.DB, error)
	requestCh               chan Request
	db                      *sql.DB
	connectionHealthy       bool
	lastConnectionCheckTime time.Time
	retryQueue              []Request
	statsTracker            common.WriterStatsTracker
}

type dbConnectionStatus struct {
	healthy bool
}

type columnWithDeclaration struct {
	column           Column
	declaration      string
	dataTypeMismatch bool
}

func CreateDbWriter(
	log *slog.Logger,
	ctx context.Context,
	pluginConfig config.PluginConfig,
	connectionFactoryFn func() (*sql.DB, error),
	requestCh chan Request,
	statsTracker common.WriterStatsTracker) *DbWriter {
	return &DbWriter{
		log:                 log,
		ctx:                 ctx,
		config:              pluginConfig,
		connectionFactoryFn: connectionFactoryFn,
		requestCh:           requestCh,
		retryQueue:          make([]Request, 0, 10),
		statsTracker:        statsTracker,
	}
}

func (w *DbWriter) Init() error {
	return w.connect()
}

func (w *DbWriter) Run() {
	run := true
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

RequestProcessing:

	for run {
		select {
		case request, ok := <-w.requestCh:
			if ok {
				w.processRequestAndMaybeRetryQueue(&request)
			} else {
				run = false
				break RequestProcessing
			}
			break
		case <-ticker.C:
			w.checkConnection()
			break
		}
	}

	err := w.close()

	if err == nil {
		w.log.Info("terminated successfully")
	} else {
		w.log.Error("terminating with error", "error", err)
	}
}

func (w *DbWriter) connect() error {
	db, err := w.connectionFactoryFn()

	if err != nil {
		return fmt.Errorf("unable to connect to database: %v", err)
	}

	err = db.PingContext(w.ctx)

	if err != nil {
		return fmt.Errorf("unable to connect to database: %v", err)
	}

	w.db = db
	w.connectionHealthy = true
	w.lastConnectionCheckTime = time.Now()

	return nil
}

func (w *DbWriter) close() error {
	if w.db == nil {
		return nil
	}

	err := w.db.Close()

	if err != nil {
		return fmt.Errorf("unable to close database connection: %v", err)
	}

	w.db = nil

	return nil
}

func (w *DbWriter) checkConnection() {
	if time.Since(w.lastConnectionCheckTime) < 59*time.Second {
		return
	}

	if !w.connectionHealthy {
		w.lastConnectionCheckTime = time.Now()
		err := w.db.PingContext(w.ctx)

		if err != nil {
			w.log.Warn("connection still down", "error", err)
			return
		}

		w.log.Info("connection reestablished")
		w.connectionHealthy = true
	}

	if len(w.retryQueue) == 0 {
		return
	}

	w.connectionHealthy = w.processRetryQueue()
}

func (w *DbWriter) processRetryQueue() bool {
	oldCount := len(w.retryQueue)

	if oldCount == 0 {
		return true
	}

	w.log.Info("retrying requests", "count", oldCount)

	connectionHealthy, queue, i := w.processRetryQueueSnapshot()

	if connectionHealthy && len(w.retryQueue) > 0 {
		// If any requests failed and enqueued for retry, despite ending the run with a healthy connection,
		// it's possible the requests failed due to a missing table that was re-created at a later point in the
		// run.  Run through the retry queue one more time.
		w.log.Info("requests re-enqueued during retry run, retrying immediately", "count", len(w.retryQueue))

		connectionHealthy, queue, i = w.processRetryQueueSnapshot()
	}

	if !connectionHealthy {
		w.log.Warn("connection lost while processing retry queue")
	}

	if i < len(queue) {
		// Transfer remaining requests to the new retry queue
		w.retryQueue = append(w.retryQueue, queue[i:]...)
	}

	newCount := len(w.retryQueue)

	w.log.Info("processed requests from the retry queue", "processed", oldCount-newCount, "of", oldCount)

	if oldCount != newCount {
		w.statsTracker.UpdateRetryQueueSize(newCount)
	}

	return connectionHealthy
}

func (w *DbWriter) processRetryQueueSnapshot() (bool, []Request, int) {
	queue := w.retryQueue
	queueSize := len(queue)
	w.retryQueue = make([]Request, 0, queueSize)
	connectionHealthy := true
	i := 0

	for ; connectionHealthy && i < queueSize; i++ {
		connectionHealthy = w.processRequest(&queue[i])
	}

	return connectionHealthy, queue, i
}

func (w *DbWriter) processRequestAndMaybeRetryQueue(request *Request) {
	connectionHealthy := w.processRequest(request)
	w.lastConnectionCheckTime = time.Now()

	if w.connectionHealthy {
		if connectionHealthy {
			// No change in state: was healthy and is still healthy
		} else {
			w.log.Warn("connection lost while processing request")
			w.connectionHealthy = false
		}
	} else {
		if connectionHealthy {
			w.log.Info("connection found to be healthy while processing request")
			w.connectionHealthy = true
			w.connectionHealthy = w.processRetryQueue()
		} else {
			// No change in state: was unhealthy and is still unhealthy.
		}
	}
}

func (w *DbWriter) processRequest(request *Request) bool {
	var err error = nil
	var tableContext *TableContext = nil
	dbStatus := dbConnectionStatus{}

	if request.TableOperation.Operation != 0 {
		tableContext, err = w.processTableOperation(&request.TableOperation, &dbStatus)
	} else if request.InsertDataOperation.Data != nil {
		err = w.processInsertDataOperation(&request.InsertDataOperation, &dbStatus)
	}

	queuedForRetry := false
	var reportedError error = nil

	if err != nil {
		var retryableError *RetryableError

		if errors.As(err, &retryableError) {
			// Create a copy of the request and clear the response channel since we're hiding
			// the retry queue details from the caller.
			requestForRetry := *request
			requestForRetry.ResponseCh = nil
			w.log.Warn("request failed, enqueueing for retry", "request", requestForRetry.Describe(), "error", retryableError)
			w.retryQueue = append(w.retryQueue, requestForRetry)
			queuedForRetry = true
			reportedError = nil
		} else {
			reportedError = err
		}
	}

	if request.ResponseCh != nil {
		request.ResponseCh <- Response{
			Error:          reportedError,
			Context:        tableContext,
			QueuedForRetry: queuedForRetry,
		}

		close(request.ResponseCh)
	}

	if err == nil {
		w.statsTracker.ReportSuccess(len(w.retryQueue))
	} else {
		w.statsTracker.ReportFailure(err, len(w.retryQueue))
	}

	return dbStatus.healthy
}

func (w *DbWriter) processTableOperation(operation *TableOperation, dbStatus *dbConnectionStatus) (*TableContext, error) {
	if operation.Operation == TableOperationCreateIfNotExists {
		return w.processTableCreateIfNotExists(operation, dbStatus)
	}

	return nil, fmt.Errorf("unknown table operation: %d", operation.Operation)
}

func (w *DbWriter) processTableCreateIfNotExists(operation *TableOperation, dbStatus *dbConnectionStatus) (*TableContext, error) {
	// Keep the lowercase name used by the history reader. Quote it as one
	// identifier in statements, but pass the name itself to catalog queries.
	tableName := strings.ToLower(operation.Name)

	tableContext := TableContext{
		tableName:          tableName,
		fields:             w.buildSourceFields(operation.Columns),
		insertStatement:    w.buildInsertStatement(tableName, operation.Columns),
		hasOnChangeColumns: w.calculateHasOnChangeColumns(operation.Columns),
	}

	columnsWithDeclaration, err := w.calcColumnDeclarations(operation.Columns)

	if err != nil {
		return &tableContext, err
	}

	tableContext.columns = columnsWithDeclaration

	exists, err := w.tableExists(tableName, dbStatus)

	if err != nil {
		return &tableContext, err
	}

	// Mark the database connection as healthy since we were able to complete the table check query. Other statements
	// might still fail, but that's a separate problem.
	dbStatus.healthy = true

	if exists {
		missingColumns, err := w.tableContainsAllColumns(
			tableName, tableContext.columns, dbStatus)

		if err != nil {
			return &tableContext, err
		}

		if len(missingColumns) > 0 {
			err = w.addTableColumns(&tableContext, tableName, missingColumns, dbStatus)

			if err != nil {
				return &tableContext, fmt.Errorf("unable to add columns to table %s: %v", tableName, err)
			}
		}
	} else {
		err = w.createTable(tableName, operation.Columns, dbStatus)

		if err != nil {
			return &tableContext, err
		}
	}

	return &tableContext, w.ensureTimeIndex(tableName, operation.Columns, dbStatus)
}

// ensureTimeIndex creates the index that history queries depend on, on the table's time column, if the table has one.
// It is done for existing tables too, since the index used to be created by hand. A failure that is not about the
// connection is only logged: the data is still stored, and queries still work, just slowly.
func (w *DbWriter) ensureTimeIndex(tableName string, columns []Column, dbStatus *dbConnectionStatus) error {
	timeColumn := ""

	for _, column := range columns {
		if strings.EqualFold(column.Name, TimeColumnName) {
			timeColumn = column.Name
			break
		}
	}

	if timeColumn == "" {
		return nil
	}

	indexName := tableName + "_" + strings.ToLower(timeColumn) + "_idx"
	ddl := fmt.Sprintf("CREATE INDEX IF NOT EXISTS %s ON %s (%s);",
		pq.QuoteIdentifier(indexName), pq.QuoteIdentifier(tableName), timeColumn)

	_, err := w.db.ExecContext(w.ctx, ddl)

	if err == nil {
		return nil
	}

	err = w.handleDbError(fmt.Sprintf("unable to create index %s", ddl), dbStatus, err)

	var retryableError *RetryableError

	if errors.As(err, &retryableError) {
		return err
	}

	w.log.Warn("unable to create the time index, history queries on this table may be slow", "table", tableName, "error", err)

	return nil
}

func (w *DbWriter) calcColumnDeclarations(columns []Column) ([]columnWithDeclaration, error) {
	result := make([]columnWithDeclaration, len(columns))

	for i := 0; i < len(columns); i++ {
		columnType, err := columnTypeString(&columns[i], allowNotNull)

		if err != nil {
			return nil, err
		}

		result[i] = columnWithDeclaration{
			column:      columns[i],
			declaration: columnType,
		}
	}

	return result, nil
}

func (w *DbWriter) tableExists(tableName string, dbStatus *dbConnectionStatus) (bool, error) {
	rows, err := w.db.QueryContext(
		w.ctx,
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = $1", tableName)

	if err != nil {
		return false, w.handleDbError(
			fmt.Sprintf("unable to check if table %s exists", tableName),
			dbStatus,
			err)
	}

	defer func() {
		err := rows.Close()

		if err != nil {
			w.log.Error("error closing tables cursor", "error", err)
		}
	}()

	var count int

	if rows.Next() {
		err = rows.Scan(&count)

		if err != nil {
			return false, fmt.Errorf("unable to read table count: %v", err)
		}
	} else {
		return false, fmt.Errorf("no rows returned")
	}

	return count == 1, nil
}

type dbColumnResult struct {
	name      string
	dataType  int
	maxLength int
	nullable  bool
}

func (w *DbWriter) tableContainsAllColumns(
	tableName string,
	columns []columnWithDeclaration,
	dbStatus *dbConnectionStatus) ([]columnWithDeclaration, error) {
	rows, err := w.db.QueryContext(w.ctx,
		"SELECT column_name, data_type, character_maximum_length, is_nullable FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1",
		tableName)

	if err != nil {
		return nil,
			w.handleDbError(
				fmt.Sprintf("unable to retrieve table %s columns", tableName),
				dbStatus,
				err)
	}

	defer func() {
		err := rows.Close()

		if err != nil {
			w.log.Error("error closing column cursor", "error", err)
		}
	}()

	existingColumns := make([]dbColumnResult, 0, len(columns)+10)

	for rows.Next() {
		var name, dataTypeValue, nullableValue string
		var maxLength *int
		err := rows.Scan(&name, &dataTypeValue, &maxLength, &nullableValue)

		if err != nil {
			return nil,
				w.handleDbError(
					fmt.Sprintf("unable to read column info for table %s: %v", tableName, err),
					dbStatus,
					err)

		}

		dataType, err := interpretDataType(dataTypeValue)

		if err != nil {
			return nil, fmt.Errorf("unable to interpret data type %s: %w", dataTypeValue, err)
		}

		nullable, err := interpretNullable(nullableValue)

		if err != nil {
			return nil, fmt.Errorf("unable to interpret nullable value %s: %w", nullableValue, err)
		}

		existingColumns = append(existingColumns, dbColumnResult{
			name:      name,
			dataType:  dataType,
			maxLength: interpretMaxLength(maxLength),
			nullable:  nullable,
		})
	}

	requiredColumns := make(map[string]columnWithDeclaration, len(columns))

	for i := 0; i < len(columns); i++ {
		requiredColumns[strings.ToLower(columns[i].column.Name)] = columns[i]
	}

	for _, existingColumn := range existingColumns {
		key := strings.ToLower(existingColumn.name)
		requiredColumn, ok := requiredColumns[key]

		if !ok {
			// An extra column in the table is fine, we don't care
			continue
		}

		if requiredColumn.column.DataType != existingColumn.dataType {
			return nil, fmt.Errorf(
				"column %s has different data type in the existing table: expected %s, got %d",
				requiredColumn.column.Name,
				requiredColumn.declaration,
				existingColumn.dataType)
		}

		delete(requiredColumns, key)
	}

	return slices.Collect(maps.Values(requiredColumns)), nil
}

func interpretDataType(dataType string) (int, error) {
	switch dataType {
	case "integer":
		return DataTypeInt, nil
	case "bigint":
		return DataTypeBigInt, nil
	case "real":
		return DataTypeDecimal, nil
	case "double precision":
		return DataTypeBigDecimal, nil
	case "character varying":
		return DataTypeVarChar, nil
	case "timestamp with time zone":
		return DataTypeTimestamp, nil
	}

	return 0, fmt.Errorf("unknown data type: %s", dataType)
}

func interpretMaxLength(maxLength *int) int {
	if maxLength == nil {
		return 0
	}

	return *maxLength
}

func interpretNullable(nullable string) (bool, error) {
	if nullable == "YES" {
		return true, nil
	}

	if nullable == "NO" {
		return false, nil
	}

	return false, fmt.Errorf("unexpected nullable value: %s", nullable)
}

func (w *DbWriter) addTableColumns(tableContext *TableContext, tableName string, missingColumns []columnWithDeclaration, dbStatus *dbConnectionStatus) error {
	missingColumnDescription := strings.Join(
		commonslices.Apply(
			missingColumns,
			func(cwd *columnWithDeclaration) string {
				return fmt.Sprintf("%s %s", cwd.column.Name, cwd.declaration)
			}),
		", ")
	w.log.Info("altering table, adding columns", "table", tableName, "columns", missingColumnDescription)

	columns := ""

	for i, column := range missingColumns {
		// The table already has rows, which cannot have a value for the new column, so it must allow NULL even if
		// the tracked field is not nullable.
		columnType, err := columnTypeString(&column.column, disallowNotNull)

		if err != nil {
			return fmt.Errorf("unable to obtain column declaration for column %s: %w", column.column.Name, err)
		}

		if i > 0 {
			columns += ",\n "
		}

		columns += fmt.Sprintf("\tADD COLUMN %s %s", column.column.Name, columnType)
	}

	ddl := fmt.Sprintf("ALTER TABLE %s\n%s;", pq.QuoteIdentifier(tableName), columns)
	w.log.Debug("adding columns to table", "table", tableName, "ddl", ddl)
	// Implement, PostgreSQL syntax:
	// ALTER TABLE table_name
	// ADD COLUMN new_column_name data_type [constraint];

	_, err := w.db.ExecContext(w.ctx, ddl)

	if err != nil {
		return w.handleDbError(fmt.Sprintf("unable to alter table %s", ddl), dbStatus, err)
	}

	return nil
}

func (w *DbWriter) buildSourceFields(columns []Column) []reflect.StructField {
	fields := make([]reflect.StructField, len(columns))

	for i, column := range columns {
		fields[i] = column.Field
	}

	return fields
}

func (w *DbWriter) buildInsertStatement(tableName string, columns []Column) string {
	names := ""
	values := ""

	for i, column := range columns {
		if i > 0 {
			names += ", "
			values += ", "
		}

		names += column.Name
		values += fmt.Sprintf("$%d", i+1)
	}

	return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s);", pq.QuoteIdentifier(tableName), names, values)
}

func (w *DbWriter) calculateHasOnChangeColumns(columns []Column) bool {
	for i := 0; i < len(columns); i++ {
		if columns[i].Mode == common.FieldModeOnChange {
			return true
		}
	}

	return false
}

func (w *DbWriter) createTable(tableName string, columns []Column, dbStatus *dbConnectionStatus) error {
	w.log.Info("creating table", "table", tableName, "columns", columns)
	tableColumns := "\tid BIGSERIAL PRIMARY KEY"

	for _, column := range columns {
		columnType, err := columnTypeString(&column, allowNotNull)

		if err != nil {
			return fmt.Errorf("unable to obtain column type for column %s: %v", column.Name, err)
		}

		tableColumns += fmt.Sprintf(",\n\t%s %s", column.Name, columnType)
	}

	ddl := fmt.Sprintf("CREATE TABLE %s (\n%s\n);", pq.QuoteIdentifier(tableName), tableColumns)

	_, err := w.db.ExecContext(w.ctx, ddl)

	if err != nil {
		return w.handleDbError(fmt.Sprintf("unable to create table %s", ddl), dbStatus, err)
	}

	return nil
}

func (w *DbWriter) processInsertDataOperation(operation *InsertDataOperation,
	dbStatus *dbConnectionStatus) error {
	var err error
	var stmt *sql.Stmt
	var tx *sql.Tx

	tx, err = w.db.BeginTx(w.ctx, nil)

	if err != nil {
		return w.handleDbError("unable to begin transaction", dbStatus, err)
	}

	// Mark database connection as healthy since we were able to begin a transaction.  The insert statement might still
	// fail, but that's a separate problem.
	dbStatus.healthy = true

	defer func() {
		if stmt != nil {
			err := stmt.Close()

			if err != nil {
				w.log.Error("error closing prepared statement", "error", err)
			}
		}

		if tx != nil {
			err := tx.Rollback()

			if err != nil {
				w.log.Error("error rolling back transaction", "error", err)
			}
		}
	}()

	stmt, err = w.db.Prepare(operation.Context.insertStatement)

	if err != nil {
		return w.handleDataInsertDbError(
			fmt.Sprintf("unable to prepare insert statement %s", operation.Context.insertStatement),
			dbStatus,
			err)
	}

	var args []any

	if operation.InsertArgFactoryFn == nil {
		args, err = w.getInsertArgsViaReflection(operation.Data, operation.Context)
	} else {
		args, err = operation.InsertArgFactoryFn(&operation.Data)
	}

	if err != nil {
		return fmt.Errorf("unable to obtain insert arguments: %v", err)
	}

	attemptTime := time.Now()
	adjustedArgs, fullRow := w.filterOnChangeArgs(args, operation.Context, attemptTime)

	_, err = stmt.ExecContext(w.ctx, adjustedArgs...)

	closeErr := stmt.Close()
	stmt = nil

	if closeErr != nil {
		w.log.Error("error closing prepared statement", "error", closeErr)
	}

	if err != nil {
		return w.handleDbError("unable to execute insert statement", dbStatus, err)
	}

	err = tx.Commit()

	if err != nil {
		return w.handleDbError("unable to commit transaction", dbStatus, err)
	}

	tx = nil

	if operation.Context.hasOnChangeColumns {
		operation.Context.previousArgs = args

		if fullRow {
			operation.Context.lastFullRowTime = attemptTime
		}
	}

	return nil
}

func (w *DbWriter) getInsertArgsViaReflection(data any, tableContext *TableContext) ([]any, error) {
	args := make([]any, 0, len(tableContext.fields))

	for _, field := range tableContext.fields {
		value := reflect.ValueOf(data).FieldByIndex(field.Index).Interface()
		args = append(args, value)
	}

	return args, nil
}

// filterOnChangeArgs replaces the values of onchange columns that have not changed since the previous row with NULL.
// It returns the arguments to store, and whether the row is a full one, with every onchange column filled in. A row
// is full when there is nothing to compare with, or when the last full row is a checkpoint interval old, so that the
// value of an onchange column is never more than an interval back from any row.
func (w *DbWriter) filterOnChangeArgs(args []any, context *TableContext, now time.Time) ([]any, bool) {
	if !context.hasOnChangeColumns {
		return args, false
	}

	if context.previousArgs == nil {
		return args, true
	}

	argsLength := len(args)

	if argsLength != len(context.previousArgs) || argsLength != len(context.columns) {
		return args, true
	}

	checkpointInterval := w.config.EffectiveCheckpointInterval()

	if checkpointInterval > 0 && now.Sub(context.lastFullRowTime) >= checkpointInterval {
		return args, true
	}

	newArgs := make([]any, argsLength)

	for i := range args {
		if context.columns[i].column.Mode == common.FieldModeOnChange &&
			w.argsAreEqual(&context.columns[i].column, args[i], context.previousArgs[i]) {
			newArgs[i] = nil
		} else {
			newArgs[i] = args[i]
		}
	}

	return newArgs, false
}

func (w *DbWriter) argsAreEqual(_ *Column, arg any, previousArg any) bool {
	return arg == previousArg
}

func (w *DbWriter) handleDataInsertDbError(message string,
	dbStatus *dbConnectionStatus, err error) error {
	var postgresError *pq.Error

	if errors.As(err, &postgresError) {
		if postgresError.Code == "42P01" {
			// Table does not exist: This can happen if the table create attempt failed due to a network error, and
			// it was enqueued for retry.  Later the connection comes back online, and we attempt an insert into the
			// table.  In this case, we can enqueue the insert attempt for retry and try again after the current
			// contents of the retry queue are processed, since that may create the missing table.
			retryableError := NewRetryableError(
				fmt.Sprintf("%s: table does not exist: %s", message, postgresError.Message), err)
			retryableError.CausedByMissingTable = true

			return retryableError
		}
	}

	return w.handleDbError(message, dbStatus, err)
}

func (w *DbWriter) handleDbError(message string,
	dbStatus *dbConnectionStatus, err error) error {
	var networkError net.Error

	if errors.As(err, &networkError) {
		dbStatus.healthy = false
		return NewRetryableError(fmt.Sprintf("%s: network error", message), err)
	}

	return fmt.Errorf("%s: %w", message, err)
}

func columnTypeString(column *Column, allowNotNull bool) (string, error) {
	result := ""

	switch column.DataType {
	case DataTypeInt:
		result = "INT"
		break
	case DataTypeBigInt:
		result = "BIGINT"
		break
	case DataTypeDecimal:
		result = "FLOAT4"
		break
	case DataTypeBigDecimal:
		result = "FLOAT8"
		break
	case DataTypeTimestamp:
		result = "TIMESTAMP WITH TIME ZONE"
		break
	case DataTypeVarChar:
		if column.MaxLength > 0 {
			result = fmt.Sprintf("VARCHAR(%d)", column.MaxLength)
			break
		}

		result = "VARCHAR"
	default:
		return "", fmt.Errorf("unknown data type: %d", column.DataType)
	}

	if allowNotNull && !column.Nullable {
		result = fmt.Sprintf("%s NOT NULL", result)
	}

	return result, nil
}
