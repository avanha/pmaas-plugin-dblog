package trackableWrapper

import "github.com/avanha/pmaas-spi/tracking"

func trackingConfigForTest() tracking.Config {
	return tracking.Config{Name: "t", TrackingMode: tracking.ModePush}
}
