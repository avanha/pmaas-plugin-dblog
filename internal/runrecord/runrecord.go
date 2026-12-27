// Package runrecord keeps the record of the runs of the server: a row when it starts and a row when it stops cleanly.
// The rows are only ever added, through the same writer and retry queue as the entities' samples, so a start that could
// not be stored when it happened is stored when the database is back. A run that has a start and no stop did not stop
// cleanly, or has not stopped yet.
package runrecord

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/internal/schema"
	"github.com/avanha/pmaas-plugin-dblog/internal/writer"
	"github.com/avanha/pmaas-spi/tracking"
)

// TableName is the table the rows are stored in.
const TableName = "pmaas_run"

const (
	EventStart = "start"
	EventStop  = "stop"
)

// Event is a row of the table.
type Event struct {
	// RunId ties the stop of a run to its start.
	RunId     string    `track:"always,maxLength=40"`
	Event     string    `track:"always,maxLength=10"`
	EventTime time.Time `track:"always"`
}

// Columns is the stored shape of the table.
func Columns() ([]writer.Column, error) {
	entity, err := schema.Build(tracking.Config{
		Name:   TableName,
		Schema: tracking.Schema{DataStructType: reflect.TypeFor[Event]()},
	})

	if err != nil {
		return nil, err
	}

	return entity.Columns(), nil
}

// WriteFunc hands a request to the writer.
type WriteFunc func(request writer.Request) error

// Recorder writes the start and the stop of one run.
type Recorder struct {
	log       *slog.Logger
	write     WriteFunc
	runId     string
	startTime time.Time

	mutex sync.Mutex
	table *writer.TableContext
	// started is closed when RecordStart has finished, whether it worked or not.
	started chan struct{}
}

// New creates the recorder of a run that began at startTime.
func New(log *slog.Logger, write WriteFunc, startTime time.Time) (*Recorder, error) {
	id := make([]byte, 16)

	if _, err := rand.Read(id); err != nil {
		return nil, fmt.Errorf("unable to make a run id: %w", err)
	}

	return &Recorder{
		log:       log,
		write:     write,
		runId:     hex.EncodeToString(id),
		startTime: startTime,
		started:   make(chan struct{}),
	}, nil
}

// RunId identifies the run in the table.
func (r *Recorder) RunId() string {
	return r.runId
}

// RecordStart makes sure the table exists and stores the start of the run. It waits for the writer, so it should be
// called from a goroutine of its own. If the database is down the writer queues the requests for retry and says so, and
// that counts as success here.
func (r *Recorder) RecordStart(timeout time.Duration) error {
	defer close(r.started)

	columns, err := Columns()

	if err != nil {
		return err
	}

	response, err := r.roundTrip(writer.Request{
		TableOperation: writer.TableOperation{
			Operation: writer.TableOperationCreateIfNotExists,
			Name:      TableName,
			Columns:   columns,
		},
	}, timeout)

	if err != nil {
		return fmt.Errorf("unable to prepare the run table: %w", err)
	}

	r.mutex.Lock()
	r.table = response.Context
	r.mutex.Unlock()

	return r.insert(EventStart, r.startTime, timeout)
}

// RecordStop stores the clean stop of the run. It first waits, for as long as the timeout, for the start to have been
// handed to the writer, so that the stop does not overtake it. It must be called before the writer is stopped.
func (r *Recorder) RecordStop(timeout time.Duration) error {
	select {
	case <-r.started:
	case <-time.After(timeout):
		return errors.New("the start of the run was not recorded in time, so its stop was not recorded")
	}

	return r.insert(EventStop, time.Now(), timeout)
}

func (r *Recorder) insert(event string, at time.Time, timeout time.Duration) error {
	r.mutex.Lock()
	table := r.table
	r.mutex.Unlock()

	if table == nil {
		return errors.New("the run table is not available")
	}

	_, err := r.roundTrip(writer.Request{
		InsertDataOperation: writer.InsertDataOperation{
			Context: table,
			Data:    Event{RunId: r.runId, Event: event, EventTime: at},
		},
	}, timeout)

	if err != nil {
		return fmt.Errorf("unable to record the %s of the run: %w", event, err)
	}

	return nil
}

// roundTrip sends a request and waits for the writer's answer. A request the writer has queued for retry is a success.
func (r *Recorder) roundTrip(request writer.Request, timeout time.Duration) (writer.Response, error) {
	responseCh := make(chan writer.Response, 1)
	request.ResponseCh = responseCh

	if err := r.write(request); err != nil {
		return writer.Response{}, err
	}

	select {
	case response := <-responseCh:
		return response, response.Error
	case <-time.After(timeout):
		return writer.Response{}, errors.New("the writer did not answer in time")
	}
}
