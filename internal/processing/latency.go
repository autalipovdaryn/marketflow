package processing

import "time"

type LatencyRecorder interface {
	Record(time.Duration)
}
