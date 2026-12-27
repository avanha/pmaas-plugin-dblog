package runrecord

import (
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/internal/writer"
)

// fakeWriter answers requests as the writer does: a table request returns a context, an insert is recorded.
type fakeWriter struct {
	mutex     sync.Mutex
	requests  []writer.Request
	answer    func(request writer.Request) (writer.Response, bool)
	sendError error
}

func (f *fakeWriter) write(request writer.Request) error {
	f.mutex.Lock()
	f.requests = append(f.requests, request)
	f.mutex.Unlock()

	if f.sendError != nil {
		return f.sendError
	}

	response := writer.Response{Context: &writer.TableContext{}}

	if f.answer != nil {
		var respond bool
		response, respond = f.answer(request)

		if !respond {
			return nil
		}
	}

	request.ResponseCh <- response

	return nil
}

func (f *fakeWriter) events() []Event {
	f.mutex.Lock()
	defer f.mutex.Unlock()

	var events []Event

	for _, request := range f.requests {
		if event, ok := request.InsertDataOperation.Data.(Event); ok {
			events = append(events, event)
		}
	}

	return events
}

var startTime = time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)

func newRecorder(t *testing.T, f *fakeWriter) *Recorder {
	t.Helper()
	r, err := New(slog.New(slog.DiscardHandler), f.write, startTime)

	if err != nil {
		t.Fatal(err)
	}

	return r
}

func TestRecorder_WritesTheTableThenTheStartThenTheStopWithOneRunId(t *testing.T) {
	f := &fakeWriter{}
	r := newRecorder(t, f)

	if err := r.RecordStart(time.Second); err != nil {
		t.Fatal(err)
	}

	if err := r.RecordStop(time.Second); err != nil {
		t.Fatal(err)
	}

	if len(f.requests) != 3 || f.requests[0].TableOperation.Name != TableName {
		t.Fatalf("expected the table request first, got %d requests", len(f.requests))
	}

	events := f.events()

	if len(events) != 2 || events[0].Event != EventStart || events[1].Event != EventStop {
		t.Fatalf("expected a start and a stop, got %+v", events)
	}

	if events[0].RunId != r.RunId() || events[1].RunId != r.RunId() || len(r.RunId()) != 32 {
		t.Errorf("both rows must carry the run id: %+v", events)
	}

	if !events[0].EventTime.Equal(startTime) {
		t.Errorf("the start row carries the start time, got %v", events[0].EventTime)
	}

	if !events[1].EventTime.After(startTime) {
		t.Errorf("the stop row carries the time of the stop, got %v", events[1].EventTime)
	}
}

func TestRecorder_DistinctRunsHaveDistinctIds(t *testing.T) {
	if newRecorder(t, &fakeWriter{}).RunId() == newRecorder(t, &fakeWriter{}).RunId() {
		t.Fatal("two runs must not share an id")
	}
}

func TestRecorder_ARequestQueuedForRetryCountsAsRecorded(t *testing.T) {
	f := &fakeWriter{answer: func(request writer.Request) (writer.Response, bool) {
		return writer.Response{Context: &writer.TableContext{}, QueuedForRetry: true}, true
	}}
	r := newRecorder(t, f)

	if err := r.RecordStart(time.Second); err != nil {
		t.Fatalf("a start queued for retry is not a failure: %v", err)
	}
}

func TestRecorder_AFailedTableRequestMeansNothingIsRecorded(t *testing.T) {
	f := &fakeWriter{answer: func(request writer.Request) (writer.Response, bool) {
		return writer.Response{Error: errors.New("permission denied")}, true
	}}
	r := newRecorder(t, f)

	if err := r.RecordStart(time.Second); err == nil {
		t.Fatal("expected an error when the table cannot be prepared")
	}

	if err := r.RecordStop(time.Second); err == nil {
		t.Fatal("a stop cannot be recorded without a table")
	}

	if len(f.events()) != 0 {
		t.Fatal("no rows should have been sent")
	}
}

func TestRecorder_TheStopWaitsForTheStartAndGivesUpAfterTheTimeout(t *testing.T) {
	release := make(chan struct{})
	f := &fakeWriter{answer: func(request writer.Request) (writer.Response, bool) {
		<-release
		return writer.Response{Context: &writer.TableContext{}}, true
	}}
	r := newRecorder(t, f)

	go func() { _ = r.RecordStart(5 * time.Second) }()

	start := time.Now()

	if err := r.RecordStop(50 * time.Millisecond); err == nil {
		t.Fatal("expected the stop to give up when the start has not finished")
	}

	if time.Since(start) > time.Second {
		t.Fatal("the stop waited far longer than its timeout")
	}

	close(release)
}

func TestRecorder_AWriterThatNeverAnswersTimesOut(t *testing.T) {
	f := &fakeWriter{answer: func(request writer.Request) (writer.Response, bool) { return writer.Response{}, false }}
	r := newRecorder(t, f)

	if err := r.RecordStart(30 * time.Millisecond); err == nil {
		t.Fatal("expected a timeout")
	}
}

func TestRecorder_AWriteThatCannotBeQueuedIsAnError(t *testing.T) {
	r := newRecorder(t, &fakeWriter{sendError: errors.New("queue is not running")})

	if err := r.RecordStart(time.Second); err == nil {
		t.Fatal("expected an error")
	}
}
