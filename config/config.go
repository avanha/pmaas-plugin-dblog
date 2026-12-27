package config

import "time"

// DefaultCheckpointInterval is how often a table gets a full row when CheckpointInterval is not set.
const DefaultCheckpointInterval = time.Hour

type PluginConfig struct {
	DriverName     string
	DataSourceName string
	// CheckpointInterval is the longest a table goes without a full row. A column that is tracked "onchange" is
	// stored as NULL when it has not changed, so reading its value at some time means searching back for the last
	// row that has one. A full row at least this often bounds that search. Zero means DefaultCheckpointInterval;
	// a negative value turns checkpoints off.
	CheckpointInterval time.Duration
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
