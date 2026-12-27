package poller

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/internal/writer"
	"github.com/avanha/pmaas-spi/tracking"
)

type pushRow struct {
	Value          int
	LastUpdateTime time.Time
}

// pushTarget is a Trackable whose data the test changes.
type pushTarget struct {
	mutex sync.Mutex
	data  tracking.DataSample
}

func (p *pushTarget) TrackingConfig() tracking.Config { return tracking.Config{Name: "t"} }

func (p *pushTarget) Data() tracking.DataSample {
	p.mutex.Lock()
	defer p.mutex.Unlock()

	return p.data
}

func (p *pushTarget) set(value int, at time.Time) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.data = tracking.DataSample{LastUpdateTime: at, Data: pushRow{Value: value, LastUpdateTime: at}}
}

type quietStats struct{}

func (quietStats) ReportFieldCount(int)                           {}
func (quietStats) ReportPollResult(time.Time, bool, bool, string) {}
func (quietStats) ReportStatus(string)                            {}
func (quietStats) ReportStatusWithError(string, string)           {}

// written is a row the task asked the writer to store.
type written struct {
	value int
	// time is the time column of the row, as the task set it.
	time time.Time
	at   time.Time
}

type pushHarness struct {
	task    *Task
	target  *pushTarget
	signals chan struct{}
	cancel  context.CancelFunc
	done    chan struct{}

	mutex sync.Mutex
	rows  []written
}

// newPush starts the push loop of a task with the given timings. The row's arguments are [value, time].
func newPush(t *testing.T, debounce, maxWait time.Duration) *pushHarness {
	t.Helper()
	h := &pushHarness{target: &pushTarget{}, signals: make(chan struct{}, 1), done: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel

	factory := func(data *any) ([]any, error) {
		row := (*data).(pushRow)

		return []any{row.Value, row.LastUpdateTime}, nil
	}

	handler := func(request writer.Request) error {
		args, _ := request.InsertDataOperation.InsertArgFactoryFn(&request.InsertDataOperation.Data)
		h.mutex.Lock()
		h.rows = append(h.rows, written{value: args[0].(int), time: args[1].(time.Time), at: time.Now()})
		h.mutex.Unlock()
		request.ResponseCh <- writer.Response{}

		return nil
	}

	h.task = NewTask(slog.New(slog.DiscardHandler), ctx, h.target,
		tracking.Config{Name: "t", TrackingMode: tracking.ModePush, Schema: tracking.Schema{InsertArgFactoryFn: factory}},
		handler, quietStats{}).WithPush(PushOptions{
		Signals: h.signals, Debounce: debounce, MaxWait: maxWait,
	})

	go func() {
		defer close(h.done)
		h.task.runPush()
	}()

	t.Cleanup(func() {
		cancel()
		<-h.done
	})

	return h
}

func (h *pushHarness) signal() {
	select {
	case h.signals <- struct{}{}:
	default:
	}
}

func (h *pushHarness) snapshot() []written {
	h.mutex.Lock()
	defer h.mutex.Unlock()

	return append([]written(nil), h.rows...)
}

func (h *pushHarness) waitForRows(t *testing.T, n int, within time.Duration) []written {
	t.Helper()
	deadline := time.Now().Add(within)

	for time.Now().Before(deadline) {
		if rows := h.snapshot(); len(rows) >= n {
			return rows
		}

		time.Sleep(2 * time.Millisecond)
	}

	t.Fatalf("expected %d rows within %v, got %d", n, within, len(h.snapshot()))

	return nil
}

func TestPush_ARowIsWrittenSoonAfterTheTaskStartsIfTheEntityHasData(t *testing.T) {
	h := newPush(t, 30*time.Millisecond, time.Second)
	heard := time.Now().Add(-time.Minute)
	h.target.set(1, heard)

	rows := h.waitForRows(t, 1, 2*time.Second)

	if rows[0].value != 1 || !rows[0].time.Equal(heard) {
		t.Errorf("the first row is the state the entity had, with its own time: %+v", rows[0])
	}
}

func TestPush_SignalsThatArriveCloseTogetherMakeOneRow(t *testing.T) {
	h := newPush(t, 60*time.Millisecond, 2*time.Second)
	h.target.set(1, time.Now())
	h.waitForRows(t, 1, 2*time.Second)

	for i := 2; i <= 4; i++ {
		h.target.set(i, time.Now().Add(time.Duration(i)*time.Second))
		h.signal()
		time.Sleep(15 * time.Millisecond)
	}

	h.waitForRows(t, 2, 2*time.Second)
	time.Sleep(150 * time.Millisecond)
	rows := h.snapshot()

	if len(rows) != 2 {
		t.Fatalf("three signals within the debounce make one row, got %d rows: %+v", len(rows), rows)
	}

	if rows[1].value != 4 {
		t.Errorf("the row is a snapshot taken when it is written, with all three changes: %+v", rows[1])
	}
}

func TestPush_AStreamOfSignalsCannotHoldARowBackLongerThanTheMaxWait(t *testing.T) {
	h := newPush(t, 80*time.Millisecond, 250*time.Millisecond)
	h.target.set(1, time.Now())
	h.waitForRows(t, 1, 2*time.Second)
	started := time.Now()
	stop := make(chan struct{})

	go func() {
		// A signal every 30ms never lets the 80ms debounce expire.
		for i := 2; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(30 * time.Millisecond):
				h.target.set(i, time.Now().Add(time.Duration(i)*time.Second))
				h.signal()
			}
		}
	}()

	defer close(stop)

	rows := h.waitForRows(t, 2, 2*time.Second)

	if waited := rows[1].at.Sub(started); waited > 600*time.Millisecond {
		t.Errorf("a row must be written by the max wait, not held until the signals stop, waited %v", waited)
	}
}

func TestPush_ARowIsStoredWithTheTimeTheEntityHeardItAndAQuietEntityIsNotWritten(t *testing.T) {
	h := newPush(t, 20*time.Millisecond, time.Second)
	h.target.set(1, time.Now().Add(-time.Hour))
	h.waitForRows(t, 1, 2*time.Second)

	heard := time.Now().Add(-2 * time.Second)
	h.target.set(2, heard)
	h.signal()

	rows := h.waitForRows(t, 2, 2*time.Second)

	if !rows[1].time.Equal(heard) {
		t.Errorf("a change is stored with the time it happened, not the time it was written: %v vs %v", rows[1].time, heard)
	}

	// Nothing signals, so nothing is written, however long it is quiet.
	time.Sleep(300 * time.Millisecond)

	if got := len(h.snapshot()); got != 2 {
		t.Errorf("an entity that says nothing is not written, got %d rows", got)
	}
}

func TestPush_AnEntityWithNoDataYetWritesNothingUntilItHasSomeAndSignals(t *testing.T) {
	h := newPush(t, 10*time.Millisecond, time.Second)
	h.signal()
	time.Sleep(150 * time.Millisecond)

	if rows := h.snapshot(); len(rows) != 0 {
		t.Fatalf("an entity with no data has nothing to write, got %+v", rows)
	}

	h.target.set(5, time.Now())
	h.signal()

	if rows := h.waitForRows(t, 1, 2*time.Second); rows[0].value != 5 {
		t.Errorf("unexpected row %+v", rows[0])
	}
}

func TestPush_StopsWhenItsContextIsDone(t *testing.T) {
	h := newPush(t, 10*time.Millisecond, time.Second)
	h.target.set(1, time.Now())
	h.waitForRows(t, 1, 2*time.Second)
	h.cancel()

	select {
	case <-h.done:
	case <-time.After(2 * time.Second):
		t.Fatal("the push loop did not stop")
	}

	count := len(h.snapshot())
	h.target.set(2, time.Now().Add(time.Second))
	h.signal()
	time.Sleep(100 * time.Millisecond)

	if len(h.snapshot()) != count {
		t.Error("no rows are written after it stopped")
	}
}
