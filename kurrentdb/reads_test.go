package kurrentdb

import (
	"io"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/kurrent-io/KurrentDB-Client-Go/protos/kurrentdb/protocols/v1/shared"
	api "github.com/kurrent-io/KurrentDB-Client-Go/protos/kurrentdb/protocols/v1/streams"
)

// fakeRead is a read's server stream of given replies, then io.EOF.
type fakeRead struct {
	grpc.ClientStream
	replies []*api.ReadResp
}

func (f *fakeRead) Recv() (*api.ReadResp, error) {
	if len(f.replies) == 0 {
		return nil, io.EOF
	}

	reply := f.replies[0]
	f.replies = f.replies[1:]

	return reply, nil
}

// A read passes over the replies that carry no event — a filtered read's
// checkpoints, positions — rather than panic on them.
func TestReadStreamPassesOverRepliesOfNoEvent(t *testing.T) {

	event := &api.ReadResp{Content: &api.ReadResp_Event{Event: &api.ReadResp_ReadEvent{
		Event: &api.ReadResp_ReadEvent_RecordedEvent{
			Id:               &shared.UUID{Value: &shared.UUID_String_{String_: uuid.NewString()}},
			StreamIdentifier: &shared.StreamIdentifier{StreamName: []byte("s-1")},
			Metadata:         map[string]string{"type": "T", "content-type": "application/json", "created": "0"},
		},
	}}}

	checkpoint := &api.ReadResp_Checkpoint{CommitPosition: 1, PreparePosition: 1}

	read := newReadStream(readStreamParams{cancel: func() {}, inner: &fakeRead{replies: []*api.ReadResp{
		{Content: &api.ReadResp_Checkpoint_{Checkpoint: checkpoint}},
		event,
		{Content: &api.ReadResp_LastAllStreamPosition{LastAllStreamPosition: &shared.AllStreamPosition{}}},
	}}})

	got, err := read.Recv()
	require.NoError(t, err)
	require.Equal(t, "s-1", got.OriginalEvent().StreamID)

	_, err = read.Recv()
	require.ErrorIs(t, err, io.EOF)
}

// A read of $all carries its filter, as a subscription does — the server
// reads $all filtered, an index too, in either direction — and none without.
func TestReadAllRequestCarriesItsFilter(t *testing.T) {
	opts := ReadAllOptions{
		Direction: Backwards,
		From:      End{},
		Filter:    &SubscriptionFilter{Type: StreamFilterType, Prefixes: []string{"$idx-ce-account"}},
	}
	opts.setDefaults()

	req, err := toReadAllRequest(&opts, 1)
	require.NoError(t, err)

	filter := req.Options.GetFilter()
	require.NotNil(t, filter, "a filter")
	require.Equal(t, []string{"$idx-ce-account"}, filter.GetStreamIdentifier().GetPrefix())
	require.Equal(t, uint32(32), filter.GetMax(), "the subscription's default window")

	none := ReadAllOptions{}
	none.setDefaults()

	req, err = toReadAllRequest(&none, 1)
	require.NoError(t, err)
	require.IsType(t, &api.ReadReq_Options_NoFilter{}, req.Options.GetFilterOption(), "no filter")
}
