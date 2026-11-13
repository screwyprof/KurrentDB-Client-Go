package kurrentdb

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The config's logger gets a line's args as they were given: each its own, never one slice of them all.
func TestTheLoggerGetsTheArgsAsGiven(t *testing.T) {
	var got []interface{}
	conf := Configuration{Logger: func(_ LogLevel, _ string, args ...interface{}) { got = args }}

	conf.applyLogger(LogWarn, "%d", 5)

	assert.Equal(t, []interface{}{5}, got)
}
