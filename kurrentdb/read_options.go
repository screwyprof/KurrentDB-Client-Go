package kurrentdb

import (
	"time"
)

// ReadStreamOptions options of the read stream request.
type ReadStreamOptions struct {
	// Direction of the read request.
	Direction Direction
	// Starting position of the read request.
	From StreamPosition
	// Whether the read request should resolve linkTo events to their linked events.
	ResolveLinkTos bool
	// Asks for authenticated request.
	Authenticated *Credentials
	// A length of time to use for gRPC deadlines.
	Deadline *time.Duration
	// Requires the request to be performed by the leader of the cluster.
	RequiresLeader bool
}

func (o *ReadStreamOptions) kind() operationKind {
	return streamingOperation
}

func (o *ReadStreamOptions) credentials() *Credentials {
	return o.Authenticated
}

func (o *ReadStreamOptions) deadline() *time.Duration {
	return o.Deadline
}

func (o *ReadStreamOptions) requiresLeader() bool {
	return o.RequiresLeader
}

func (o *ReadStreamOptions) setDefaults() {
	if o.From == nil {
		o.From = Start{}
	}
}

// ReadAllOptions options of the read $all request.
type ReadAllOptions struct {
	// Direction of the read request.
	Direction Direction
	// Starting position of the read request.
	From AllPosition
	// Whether the read request should resolve linkTo events to their linked events.
	ResolveLinkTos bool
	// Asks for authenticated request.
	Authenticated *Credentials
	// A length of time to use for gRPC deadlines.
	Deadline *time.Duration
	// Requires the request to be performed by the leader of the cluster.
	RequiresLeader bool
	// Filter of the events read, as a subscription's: by stream prefix or regex
	// — an index's name, say — or by event type. Nil reads every event.
	Filter *SubscriptionFilter
	// How many events the server reads past at most before a checkpoint, with a
	// filter: 32 if not set.
	MaxSearchWindow int
}

func (o *ReadAllOptions) kind() operationKind {
	return streamingOperation
}

func (o *ReadAllOptions) credentials() *Credentials {
	return o.Authenticated
}

func (o *ReadAllOptions) deadline() *time.Duration {
	return o.Deadline
}

func (o *ReadAllOptions) requiresLeader() bool {
	return o.RequiresLeader
}

func (o *ReadAllOptions) setDefaults() {
	if o.From == nil {
		o.From = Start{}
	}

	if o.Filter != nil && o.MaxSearchWindow == 0 {
		o.MaxSearchWindow = 32
	}
}
