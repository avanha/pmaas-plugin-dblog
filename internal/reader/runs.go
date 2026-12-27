package reader

import (
	"time"

	"github.com/avanha/pmaas-plugin-dblog/internal/runrecord"
	"github.com/avanha/pmaas-spi/tracking"
)

// runEvent is a row of the run table.
type runEvent struct {
	id   string
	kind string
	at   time.Time
}

// pairRuns turns the rows, oldest first, into runs, oldest first. A stop is attached to the start with the same run
// id. A stop with no start in the rows is dropped, since there is nothing to say when its run began.
func pairRuns(events []runEvent) []tracking.Run {
	var runs []tracking.Run
	positions := make(map[string]int)

	for _, event := range events {
		switch event.kind {
		case runrecord.EventStart:
			if _, seen := positions[event.id]; !seen {
				positions[event.id] = len(runs)
				runs = append(runs, tracking.Run{Start: event.at})
			}
		case runrecord.EventStop:
			if position, ok := positions[event.id]; ok {
				runs[position].Stop = event.at
			}
		}
	}

	return runs
}

// overlapping keeps the runs that were going at some time in [from, to]. A run with no recorded stop ended no later
// than the start of the next, or is still going if it is the last.
func overlapping(runs []tracking.Run, from time.Time, to time.Time) []tracking.Run {
	var result []tracking.Run

	for i, run := range runs {
		if run.Start.After(to) {
			continue
		}

		end := run.Stop

		if end.IsZero() && i+1 < len(runs) {
			end = runs[i+1].Start
		}

		if !end.IsZero() && end.Before(from) {
			continue
		}

		result = append(result, run)
	}

	return result
}
