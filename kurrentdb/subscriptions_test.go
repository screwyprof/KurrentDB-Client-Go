package kurrentdb

import (
	"context"
	"sync"
	"testing"

	"github.com/kurrent-io/KurrentDB-Client-Go/protos/kurrentdb/protocols/v1/persistent"
	api "github.com/kurrent-io/KurrentDB-Client-Go/protos/kurrentdb/protocols/v1/streams"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// stream is a read in flight: it says when a Recv waits, then fails as its context ends, or at once with err. As
// gRPC's own streams do, it cancels its context on any error.
type stream struct {
	grpc.ClientStream
	ctx     context.Context
	cancel  context.CancelFunc
	waiting chan struct{}
	err     error
}

func (s stream) Context() context.Context { return s.ctx }

func (stream) Trailer() metadata.MD { return nil }

func (s stream) wait() error {
	close(s.waiting)

	if s.err != nil {
		s.cancel()

		return s.err
	}

	<-s.ctx.Done()

	return status.Error(codes.Canceled, "context canceled")
}

type streamRead struct{ stream }

func (s streamRead) Recv() (*api.ReadResp, error) { return nil, s.wait() }

type persistentRead struct{ stream }

func (s persistentRead) Recv() (*persistent.ReadResp, error) { return nil, s.wait() }

func (persistentRead) Send(*persistent.ReadReq) error { return nil }

func (persistentRead) CloseSend() error { return nil }

// levels records the level of each line logged.
type levels struct {
	mu  sync.Mutex
	got []LogLevel
}

func (l *levels) logger() *logger {
	return &logger{callback: func(level LogLevel, _ string, _ ...interface{}) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.got = append(l.got, level)
	}}
}

// dropCases: a drop the subscriber made, by Close or by its context, is logged at debug; one the server made, at
// error.
var dropCases = []struct {
	name string
	err  error
	end  func(close func() error, parent context.CancelFunc)
	want LogLevel
}{
	{name: "closed", end: func(close func() error, _ context.CancelFunc) { _ = close() }, want: LogDebug},
	{name: "its context canceled", end: func(_ func() error, parent context.CancelFunc) { parent() }, want: LogDebug},
	{name: "dropped by the server", err: status.Error(codes.Unavailable, "server gone"), want: LogError},
}

// assertDropLogged checks the drop's line, the first, is at want; a drop logged at debug logs nothing at error.
// A drop the server made may log more after it: the client's reaction to the failure.
func assertDropLogged(t *testing.T, want LogLevel, got []LogLevel) {
	t.Helper()

	if assert.NotEmpty(t, got) {
		assert.Equal(t, want, got[0], "the drop's line")
	}

	if want == LogDebug {
		assert.NotContains(t, got, LogError)
	}
}

// A subscription a Recv waits on, ended by its subscriber, logs its drop at debug: a stop is no error. A drop the
// server made is logged at error, and one the server made unavailable tells the client to reconnect. Either way, the
// drop's error is an *Error.
func TestASubscriptionsDropIsAnErrorOnlyIfTheSubscriberDidntEndIt(t *testing.T) {
	for _, c := range dropCases {
		t.Run(c.name, func(t *testing.T) {
			var logged levels

			parent, parentCancel := context.WithCancel(context.Background())
			defer parentCancel()

			ctx, cancel := context.WithCancel(parent)
			s := stream{ctx: ctx, cancel: cancel, waiting: make(chan struct{}), err: c.err}
			reconnects := make(chan reconnect, 1)
			client := &Client{grpcClient: &grpcClient{logger: logged.logger(), reconnects: reconnects}}
			sub := newSubscription(client, &connectionHandle{}, parent, cancel, streamRead{s}, "id")

			dropped := make(chan *SubscriptionEvent)
			go func() { dropped <- sub.Recv() }()

			<-s.waiting
			if c.end != nil {
				c.end(sub.Close, parentCancel)
			}

			event := <-dropped
			if assert.NotNil(t, event.SubscriptionDropped) {
				var kurrentErr *Error
				assert.ErrorAs(t, event.SubscriptionDropped.Error, &kurrentErr)
			}
			assertDropLogged(t, c.want, logged.got)
			assert.Equal(t, c.want == LogError, len(reconnects) == 1, "a reconnect notice")
		})
	}
}

// A persistent subscription logs its drop as a subscription does.
func TestAPersistentSubscriptionsDropIsAnErrorOnlyIfTheSubscriberDidntEndIt(t *testing.T) {
	for _, c := range dropCases {
		t.Run(c.name, func(t *testing.T) {
			var logged levels

			parent, parentCancel := context.WithCancel(context.Background())
			defer parentCancel()

			ctx, cancel := context.WithCancel(parent)
			s := stream{ctx: ctx, cancel: cancel, waiting: make(chan struct{}), err: c.err}
			sub := newPersistentSubscription(persistentRead{s}, "id", parent, cancel, logged.logger())

			dropped := make(chan *PersistentSubscriptionEvent)
			go func() { dropped <- sub.Recv() }()

			<-s.waiting
			if c.end != nil {
				c.end(sub.Close, parentCancel)
			}

			assert.NotNil(t, (<-dropped).SubscriptionDropped)
			assertDropLogged(t, c.want, logged.got)
		})
	}
}
