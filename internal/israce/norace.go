//go:build !race

// Package israce reports whether the race detector is on, for tests whose
// allocation counts it changes or that it only slows down.
package israce

// On is true under the race detector.
const On = false
