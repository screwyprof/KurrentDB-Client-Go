package kurrentdb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

// A call that requires the leader — of its options, or of a client preferring
// the leader — sends requires-leader to the server: in the call's outgoing
// metadata, which gRPC sends, never its incoming, which it doesn't.
func TestACallRequiringTheLeaderSendsIt(t *testing.T) {
	for name, tc := range map[string]struct {
		preference NodePreference
		requires   bool
		want       []string
	}{
		"a leader-preferring client":            {NodePreferenceLeader, false, []string{"true"}},
		"a call requiring it":                   {NodePreferenceFollower, true, []string{"true"}},
		"a follower-preferring client, no call": {NodePreferenceFollower, false, nil},
	} {
		t.Run(name, func(t *testing.T) {
			conf := &Configuration{NodePreference: tc.preference}

			opts := &ReadStreamOptions{RequiresLeader: tc.requires}

			_, ctx, cancel := configureGrpcCall(context.Background(), conf, opts, nil, nil)
			defer cancel()

			md, _ := metadata.FromOutgoingContext(ctx)
			require.Equal(t, tc.want, md.Get("requires-leader"))
		})
	}
}
