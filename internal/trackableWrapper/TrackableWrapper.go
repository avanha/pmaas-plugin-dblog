package trackableWrapper

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/config"
	"github.com/avanha/pmaas-plugin-dblog/data"
	"github.com/avanha/pmaas-plugin-dblog/internal/poller"
	spi "github.com/avanha/pmaas-spi"
	"github.com/avanha/pmaas-spi/tracking"
)

type TrackableWrapper struct {
	log                     *slog.Logger
	container               spi.IPMAASContainer
	trackable               tracking.Trackable
	pollTaskCancelFn        context.CancelFunc
	id                      string
	name                    string
	trackingConfig          tracking.Config
	fieldCount              int
	registrationTime        time.Time
	status                  string
	pollCount               int
	lastPollTime            time.Time
	successCount            int
	lastSuccessTime         time.Time
	softFailureCount        int
	lastSoftFailureTime     time.Time
	failureCount            int
	lastFailureTime         time.Time
	lastFailureErrorMessage string
	writeRequestHandlerFn   poller.WriteRequestHandlerFunc
	historyRepo             tracking.TrackableHistoryRepo
	stub                    *Stub
	// signals receives a value when the entity says its data has changed (push tracking), and pushTimings is how long
	// to debounce and to wait at most.
	signals     chan struct{}
	pushTimings config.PushTimings
}

// changeSignal is the handle given to a push-tracked entity. It never blocks: if a signal is already waiting, the new one
// is part of it.
type changeSignal struct {
	signals chan<- struct{}
}

func (s changeSignal) Signal() {
	select {
	case s.signals <- struct{}{}:
	default:
	}
}

// ChangeSignal is what the entity calls to say its data has changed, when it is tracked by push.
func (w *TrackableWrapper) ChangeSignal() tracking.ChangeSignal {
	return changeSignal{signals: w.signals}
}

// SetPushTimings sets the timings used for the entity when it does not set its own.
func (w *TrackableWrapper) SetPushTimings(timings config.PushTimings) {
	w.pushTimings = timings
}

func NewTrackableWrapper(
	log *slog.Logger,
	container spi.IPMAASContainer,
	writeRequestHandlerFn poller.WriteRequestHandlerFunc,
	trackable tracking.Trackable,
	trackingConfig tracking.Config,
	entityId string,
	name string,
	historyRepo tracking.TrackableHistoryRepo,
) *TrackableWrapper {
	return &TrackableWrapper{
		log:                   log,
		container:             container,
		trackable:             trackable,
		trackingConfig:        trackingConfig,
		writeRequestHandlerFn: writeRequestHandlerFn,
		id:                    entityId,
		name:                  name,
		historyRepo:           historyRepo,
		signals:               make(chan struct{}, 1),
		pushTimings:           config.PluginConfig{}.EffectivePushTimings(),
	}
}

// Poll runs a polling task to track and update the state of the associated TrackableWrapper entity.
// This function continues to run until the given parent context is canceled, or this specific poller
// is canceled via a call to CancelPollTask.  As this is a long-running task, the recommended use is to
// call this from a new goroutine.
func (w *TrackableWrapper) Poll() {
	resultCh := make(chan *poller.Task)
	err := w.container.EnqueueOnPluginGoRoutine(func() {
		resultCh <- w.initPoll()
		close(resultCh)
	})

	if err != nil {
		w.log.Error("unable to enqueue initPoll on plugin goroutine", "entity", w.name, "error", err)
		return
	}

	task := <-resultCh

	if task == nil {
		return
	}

	task.Run()
}

func (w *TrackableWrapper) initPoll() *poller.Task {
	if w.pollTaskCancelFn != nil {
		// A poll task it already running
		return nil
	}

	statsTrackerAdapter := PollerStatsTrackerAdapter{
		container:     w.container,
		entityWrapper: w,
	}
	taskCtx, pollTaskCancelFn := context.WithCancel(context.Background())
	w.pollTaskCancelFn = pollTaskCancelFn

	task := poller.NewTask(w.log, taskCtx, w.trackable, w.trackingConfig, w.writeRequestHandlerFn, statsTrackerAdapter)

	if w.trackingConfig.TrackingMode == tracking.ModePush {
		timings := w.pushTimings.Override(
			w.trackingConfig.PushDebounce, w.trackingConfig.PushMaxWait)
		task.WithPush(poller.PushOptions{
			Signals:  w.signals,
			Debounce: timings.Debounce,
			MaxWait:  timings.MaxWait,
		})
	}

	return task
}

func (w *TrackableWrapper) CancelPollTask() {
	if w.pollTaskCancelFn == nil {
		w.log.Debug("no poll task is running", "entity", w.name)
		return
	}

	if w.pollTaskCancelFn != nil {
		w.pollTaskCancelFn()
		w.pollTaskCancelFn = nil
	}
}

// HasHistory reports whether the entity can be given a history repo.
func (t *TrackableWrapper) HasHistory() bool {
	return t.historyRepo != nil
}

// GetStub returns the history repo for the entity, which can be cut off when the plugin stops or the entity goes
// away. Only one stub is created. It is only called from the plugin goroutine, and returns nil when the entity has
// no history to read.
func (t *TrackableWrapper) GetStub() tracking.TrackableHistoryRepo {
	if t.historyRepo == nil {
		return nil
	}

	if t.stub == nil {
		t.stub = NewStub(t.log, t.name, t.historyRepo)
	}

	return t.stub
}

func (t *TrackableWrapper) CloseStubIfPresent() {
	if t.stub != nil {
		t.stub.Close()
		t.stub = nil
	}
}

func (w *TrackableWrapper) ToLoggedTrackableEntity() data.LoggedTrackableEntity {
	return data.LoggedTrackableEntity{
		Id:                  w.id,
		Name:                w.name,
		Status:              w.status,
		TrackingMode:        getTrackingModeDescription(w.trackingConfig.TrackingMode),
		PollIntervalSeconds: w.trackingConfig.PollIntervalSeconds,
		DataSource: fmt.Sprintf("%s/%s", w.trackingConfig.Schema.DataStructType.PkgPath(),
			w.trackingConfig.Schema.DataStructType.Name()),
		FieldCount:              w.fieldCount,
		HasArgFactoryFunction:   w.trackingConfig.Schema.InsertArgFactoryFn != nil,
		RegistrationTime:        w.registrationTime,
		PollCount:               w.pollCount,
		LastPollTime:            w.lastPollTime,
		SuccessCount:            w.successCount,
		LastSuccessTime:         w.lastSuccessTime,
		SoftFailureCount:        w.softFailureCount,
		LastSoftFailureTime:     w.lastSoftFailureTime,
		FailureCount:            w.failureCount,
		LastFailureTime:         w.lastFailureTime,
		LastFailureErrorMessage: w.lastFailureErrorMessage,
	}
}

func getTrackingModeDescription(trackingMode int) string {
	switch trackingMode {
	case tracking.ModePoll:
		return "Polling"
	case tracking.ModePush:
		return "Push"
	default:
		return "Unknown"
	}
}
