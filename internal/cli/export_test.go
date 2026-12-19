package cli

import "time"

// SetSchemaRetry changes the first wait of the schema check after a failure. A zero value restores the default.
func SetSchemaRetry(d time.Duration) {
	if d == 0 {
		d = defaultSchemaRetry
	}
	schemaRetry = d
}
