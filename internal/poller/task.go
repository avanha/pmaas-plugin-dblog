package poller

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/avanha/pmaas-plugin-dblog/internal/common"
	"github.com/avanha/pmaas-plugin-dblog/internal/schema"
	"github.com/avanha/pmaas-plugin-dblog/internal/writer"
	"github.com/avanha/pmaas-spi/tracking"
)

type WriteRequestHandlerFunc func(request writer.Request) error
type Task struct {
	log                   *slog.Logger
	ctx                   context.Context
	target                tracking.Trackable
	trackingConfig        tracking.Config
	initialDelaySeconds   int
	intervalSeconds       int
	targetName            string
	writeRequestHandlerFn WriteRequestHandlerFunc
	writerContext         *writer.TableContext
	statsTracker          common.PollerStatsTracker
}

func NewTask(log *slog.Logger, ctx context.Context, target tracking.Trackable, trackingConfig tracking.Config,
	writeRequestHandlerFun WriteRequestHandlerFunc,
	tracker common.PollerStatsTracker) *Task {
	return &Task{
		log:                   log,
		ctx:                   ctx,
		target:                target,
		initialDelaySeconds:   30,
		trackingConfig:        trackingConfig,
		intervalSeconds:       trackingConfig.PollIntervalSeconds,
		targetName:            target.TrackingConfig().Name,
		writeRequestHandlerFn: writeRequestHandlerFun,
		statsTracker:          tracker,
	}
}

func (t *Task) Run() {
	t.statsTracker.ReportStatus("Initial delay")
	run := t.wait(time.Duration(t.initialDelaySeconds) * time.Second)

	if run {
		t.statsTracker.ReportStatus("Initializing storage")
		err := t.ensureStorage()
		if err == nil {
			t.statsTracker.ReportStatus("Running")
		} else {
			message := fmt.Sprintf("poller [%s]: Unable to ensure storage, stopping: %v", t.targetName, err)
			t.statsTracker.ReportStatusWithError("Failed", message)
			t.log.Error("unable to ensure storage, stopping", "entity", t.targetName, "error", err)
			run = false
		}
	}

	if run {
		ticker := time.NewTicker(time.Duration(t.intervalSeconds) * time.Second)
		defer ticker.Stop()

		for run {
			t.poll()
			run = t.waitForTick(ticker)
		}
	}

	t.log.Debug("terminated", "entity", t.targetName)
	t.statsTracker.ReportStatus("Terminated")
}

func (t *Task) waitForTick(ticker *time.Ticker) bool {
	for {
		select {
		case <-t.ctx.Done():
			return false
		case <-ticker.C:
			return true
		}
	}
}

func (t *Task) ensureStorage() error {
	tableName := t.trackingConfig.Name
	columns, err := t.calculateColumns()

	if err != nil {
		return fmt.Errorf("unable to calculate columns for %s: %w", t.trackingConfig.Name, err)
	}

	columnCount := len(columns)

	if columnCount == 0 {
		return fmt.Errorf("unable to obtain any columns for %s", t.trackingConfig.Name)
	}

	t.statsTracker.ReportFieldCount(columnCount)

	responseCh := make(chan writer.Response, 1)
	err = t.writeRequestHandlerFn(
		writer.Request{
			TableOperation: writer.TableOperation{
				Operation: writer.TableOperationCreateIfNotExists,
				Name:      tableName,
				Columns:   columns,
			},
			ResponseCh: responseCh,
		})

	if err != nil {
		close(responseCh)
		return fmt.Errorf("unable to execute table %s creation request: %w", tableName, err)
	}

	response := <-responseCh

	if response.Error != nil {
		return response.Error
	}

	t.writerContext = response.Context

	return nil
}

func (t *Task) calculateColumns() ([]writer.Column, error) {
	entity, err := schema.Build(t.trackingConfig)

	if err != nil {
		return nil, err
	}

	return entity.Columns(), nil
}

func (t *Task) poll() {
	t.log.Debug("polling", "entity", t.targetName)
	now := time.Now()
	dataSample := t.target.Data()
	dataInsertAttempted := false
	dataInsertQueuedForRetry := false
	dataInsertErrorMessage := ""

	if dataSample.LastUpdateTime.IsZero() {
		t.log.Debug("received data with a zero update time", "entity", t.targetName)
	} else {
		t.log.Debug("received data", "entity", t.targetName, "data", dataSample.Data)
		dataInsertAttempted = true
		responseCh := make(chan writer.Response, 1)
		err := t.writeRequestHandlerFn(
			writer.Request{
				InsertDataOperation: writer.InsertDataOperation{
					Context:            t.writerContext,
					Data:               dataSample.Data,
					InsertArgFactoryFn: t.trackingConfig.Schema.InsertArgFactoryFn,
				},
				ResponseCh: responseCh,
			})

		if err != nil {
			close(responseCh)
			dataInsertErrorMessage = fmt.Sprintf("Error scheduling data insert request: %v", err)
			t.statsTracker.ReportPollResult(now, dataInsertAttempted, false, dataInsertErrorMessage)
			t.log.Error("error scheduling data insert request", "entity", t.targetName, "error", err)

			return
		}

		response := <-responseCh

		if response.Error != nil {
			dataInsertErrorMessage = fmt.Sprintf("Error inserting data: %v", err)
			t.log.Error("error inserting data", "entity", t.targetName, "error", response.Error)
		} else {
			t.log.Debug("data inserted", "entity", t.targetName)
			dataInsertQueuedForRetry = response.QueuedForRetry
		}
	}

	t.statsTracker.ReportPollResult(now, dataInsertAttempted, dataInsertQueuedForRetry, dataInsertErrorMessage)
}

func (t *Task) wait(duration time.Duration) bool {
	timer := time.NewTimer(duration)

	for {
		select {
		case <-t.ctx.Done():
			timer.Stop()
			return false

		case <-timer.C:
			return true
		}
	}
}
