package seal

// SetLegacyClient makes Establish behave as a client from before the offer
// of first bytes in message 1, until the returned function is called.
func SetLegacyClient() (restore func()) {
	legacyClient = true
	return func() { legacyClient = false }
}
