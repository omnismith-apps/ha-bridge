package publish

import "time"

// MissingRecordWait exposes the wait limit to tests.
const MissingRecordWait = missingRecordWait

// SetClock replaces the clock of a publisher.
func SetClock(p *Publisher, now func() time.Time) { p.now = now }

// SetLimits changes the size of one step and the limits of one flush.
func SetLimits(p *Publisher, step, maxItems int, maxTime time.Duration) {
	p.stepSize, p.maxItems, p.maxTime = step, maxItems, maxTime
}
