package publish

import "time"

// MissingRecordWait exposes the wait limit to tests.
const MissingRecordWait = missingRecordWait

// SetClock replaces the clock of a publisher.
func SetClock(p *Publisher, now func() time.Time) { p.now = now }
