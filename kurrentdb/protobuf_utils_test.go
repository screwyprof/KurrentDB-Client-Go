package kurrentdb

import (
	"testing"

	"github.com/stretchr/testify/require"

	persistent "github.com/kurrent-io/KurrentDB-Client-Go/protos/kurrentdb/protocols/v1/persistent"
	api "github.com/kurrent-io/KurrentDB-Client-Go/protos/kurrentdb/protocols/v1/streams"
)

// An event whose created date doesn't parse reads with none — the zero time,
// as an id that doesn't parse reads as none — never ending the process.
func TestACreatedDateThatDoesNotParseReadsAsNone(t *testing.T) {
	bad := map[string]string{systemMetadataKeysCreated: "not ticks"}

	require.True(t, createdFromProto(&api.ReadResp_ReadEvent_RecordedEvent{Metadata: bad}).IsZero())
	require.True(t, createdFromPersistentProto(&persistent.ReadResp_ReadEvent_RecordedEvent{Metadata: bad}).IsZero())
}
