package vectorapi

import "time"

const (
	defaultTapLimit    = 100
	defaultTapInterval = 500
	tapRetryDelay      = time.Second
)

func tapLimit(req TapRequest) int {
	if req.Limit > 0 {
		return req.Limit
	}
	return defaultTapLimit
}

func tapInterval(req TapRequest) int {
	if req.Interval > 0 {
		return req.Interval
	}
	return defaultTapInterval
}
