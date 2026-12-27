package config

import "time"

// DefaultCheckpointInterval is how often a table gets a full row when CheckpointInterval is not set.
const DefaultCheckpointInterval = time.Hour

const (
	// DefaultPushDebounce and DefaultPushMaxWait are the timings of an entity that is tracked by push
	// (tracking.ModePush) when neither it nor PluginConfig sets its own.
	DefaultPushDebounce = 2 * time.Second
	DefaultPushMaxWait  = 10 * time.Second
)

type PluginConfig struct {
	DriverName     string
	DataSourceName string
	// CheckpointInterval is the longest a table goes without a full row. A column that is tracked "onchange" is
	// stored as NULL when it has not changed, so reading its value at some time means searching back for the last
	// row that has one. A full row at least this often bounds that search. Zero means DefaultCheckpointInterval;
	// a negative value turns checkpoints off.
	CheckpointInterval time.Duration

	// PushDebounce is how long after a change is signaled a push-tracked entity is sampled, restarted by each further
	// signal, so that changes that arrive close together become one row. Zero means DefaultPushDebounce. An entity can
	// set its own in its tracking config.
	PushDebounce time.Duration
	// PushMaxWait is the longest a row is held back by a stream of signals. Zero means DefaultPushMaxWait.
	PushMaxWait time.Duration
}

// PushTimings are the debounce and the longest wait of a push-tracked entity.
type PushTimings struct {
	Debounce time.Duration
	MaxWait  time.Duration
}

// EffectivePushTimings returns the timings to use for entities that do not set their own.
func (c PluginConfig) EffectivePushTimings() PushTimings {
	return PushTimings{
		Debounce: positiveOr(c.PushDebounce, DefaultPushDebounce),
		MaxWait:  positiveOr(c.PushMaxWait, DefaultPushMaxWait),
	}
}

// Override returns the timings with those of an entity that has set its own (a value above zero) in place of them.
func (t PushTimings) Override(debounce time.Duration, maxWait time.Duration) PushTimings {
	return PushTimings{
		Debounce: positiveOr(debounce, t.Debounce),
		MaxWait:  positiveOr(maxWait, t.MaxWait),
	}
}

func positiveOr(value time.Duration, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}

	return fallback
}

// EffectiveCheckpointInterval returns the checkpoint interval to use, or zero when checkpoints are off.
func (c PluginConfig) EffectiveCheckpointInterval() time.Duration {
	if c.CheckpointInterval < 0 {
		return 0
	}

	if c.CheckpointInterval == 0 {
		return DefaultCheckpointInterval
	}

	return c.CheckpointInterval
}
