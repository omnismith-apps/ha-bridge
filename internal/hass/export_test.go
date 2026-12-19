package hass

import "time"

// SetTiming changes the reconnect delays and the ping timing of a client.
// Tests use it to run in milliseconds.
func SetTiming(c *Client, backoffBase, backoffMax, pingInterval, pingTimeout time.Duration) {
	c.backoffBase, c.backoffMax = backoffBase, backoffMax
	c.pingInterval, c.pingTimeout = pingInterval, pingTimeout
}

// WebsocketURL exposes the address builder to tests.
func WebsocketURL(base string) (string, error) { return websocketURL(base) }

// Delay exposes the reconnect delay to tests.
func Delay(c *Client, attempt int) time.Duration { return c.delay(attempt) }
