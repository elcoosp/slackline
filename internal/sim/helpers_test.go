package sim

import "github.com/elcoosp/slackline/internal/estimate"

func estimateCfg() estimate.Config {
	return estimate.Config{MinSamples: 4}
}
