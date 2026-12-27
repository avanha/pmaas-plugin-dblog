package config

import (
	"testing"
	"time"
)

func TestPushTimings_DefaultsThenPluginThenEntity(t *testing.T) {
	defaults := PluginConfig{}.EffectivePushTimings()

	if defaults.Debounce != 2*time.Second || defaults.MaxWait != 10*time.Second {
		t.Errorf("unexpected defaults %+v", defaults)
	}

	plugin := PluginConfig{PushDebounce: time.Second}.EffectivePushTimings()

	if plugin.Debounce != time.Second || plugin.MaxWait != 10*time.Second {
		t.Errorf("the plugin's settings replace only the ones it sets: %+v", plugin)
	}

	entity := plugin.Override(0, 3*time.Second)

	if entity.Debounce != time.Second || entity.MaxWait != 3*time.Second {
		t.Errorf("an entity's settings replace only the ones it sets: %+v", entity)
	}

	if negative := (PluginConfig{PushDebounce: -time.Second}).EffectivePushTimings(); negative.Debounce != 2*time.Second {
		t.Errorf("a value that is not above zero takes the default, got %v", negative.Debounce)
	}
}
