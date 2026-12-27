package trackableWrapper

import (
	"testing"
	"time"
)

func TestChangeSignal_NeverBlocksAndCoalescesSignalsThatAreWaiting(t *testing.T) {
	w := NewTrackableWrapper(nil, nil, nil, nil, trackingConfigForTest(), "id", "name", nil)
	signal := w.ChangeSignal()
	done := make(chan struct{})

	go func() {
		defer close(done)

		for range 1000 {
			signal.Signal()
		}
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Signal blocked with nobody receiving")
	}

	if len(w.signals) != 1 {
		t.Errorf("signals that wait are coalesced into one, got %d waiting", len(w.signals))
	}

	<-w.signals
	signal.Signal()

	if len(w.signals) != 1 {
		t.Error("a signal after the wait was handled must get through")
	}
}
