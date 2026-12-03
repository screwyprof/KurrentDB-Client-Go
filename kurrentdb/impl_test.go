package kurrentdb

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// downConfig is a client's configuration of a server that isn't there: a
// port nothing listens on, found no node at the first try.
func downConfig(t *testing.T) Configuration {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	address := listener.Addr().String()
	require.NoError(t, listener.Close())

	config, err := ParseConnectionString("kurrentdb://" + address + "?tls=false&maxDiscoverAttempts=1")
	require.NoError(t, err)

	return *config
}

// A client that found no node isn't closed for it: the next call looks again,
// the server may be up by then.
func TestAClientThatFoundNoNodeLooksAgain(t *testing.T) {
	client := newGrpcClient(downConfig(t))
	defer client.close()

	for range 2 {
		_, err := client.getConnectionHandle(context.Background())

		var kdbErr *Error
		require.True(t, errors.As(err, &kdbErr), "the client's error, not %v", err)
		require.NotEqual(t, ErrorCodeConnectionClosed, kdbErr.Code(), "not closed: it looks again")
	}
}

// Calls in flight while the client looks for a node in vain, then closes,
// all end: those waiting for the answer and those waiting to ask alike.
func TestCallsInFlightAsTheClientClosesAllEnd(t *testing.T) {
	client := newGrpcClient(downConfig(t))

	var wg sync.WaitGroup

	for range 8 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			_, _ = client.getConnectionHandle(context.Background())
		}()
	}

	time.Sleep(50 * time.Millisecond)
	client.close()

	ended := make(chan struct{})
	go func() { wg.Wait(); close(ended) }()

	select {
	case <-ended:
	case <-time.After(10 * time.Second):
		t.Fatal("calls in flight hang after close")
	}
}

// Getting a connection ends with its context, though the client looks for a
// node a while longer: the caller and one waiting behind it alike.
func TestGettingAConnectionEndsWithItsContext(t *testing.T) {
	config := downConfig(t)
	config.MaxDiscoverAttempts = 10 // a second of looking, at 100 ms a try

	client := newGrpcClient(config)
	defer client.close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup

	for range 2 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			start := time.Now()
			_, err := client.getConnectionHandle(ctx)

			assert.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Less(t, time.Since(start), 500*time.Millisecond)
		}()
	}

	wg.Wait()
}

// Asking the server's version ends with its context, as every call does,
// though the client looks for a node a while longer.
func TestAskingTheServerVersionEndsWithItsContext(t *testing.T) {
	config := downConfig(t)
	config.MaxDiscoverAttempts = 10 // a second of looking, at 100 ms a try

	client, err := NewClient(&config)
	require.NoError(t, err)

	defer func() { _ = client.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err = client.GetServerVersion(ctx)

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), 500*time.Millisecond)
}

// An error's reconnect notice never waits on the state machine, busy looking
// for a node: the failing call's error comes at once, whatever its context.
func TestAnErrorsReconnectNoticeNeverWaits(t *testing.T) {
	config := downConfig(t)
	config.MaxDiscoverAttempts = 10 // a second of looking, at 100 ms a try

	client := newGrpcClient(config)
	defer client.close()

	go func() { _, _ = client.getConnectionHandle(context.Background()) }() // the machine, looking

	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	err := client.handleError(&connectionHandle{}, metadata.MD{}, status.Error(codes.Unavailable, "gone"))

	require.Error(t, err)
	require.Less(t, time.Since(start), 200*time.Millisecond)
}

// Notices wait their turn, none replacing another: one about a connection
// gone since, which the state machine ignores, never takes the place of one
// about the connection it holds.
func TestReconnectNoticesWaitTheirTurn(t *testing.T) {
	current, stale := reconnect{correlation: uuid.New()}, reconnect{correlation: uuid.New()}
	client := &grpcClient{reconnects: make(chan reconnect, reconnectsWaiting)}

	client.notify(current)
	client.notify(stale)

	require.Equal(t, current, <-client.reconnects)
	require.Equal(t, stale, <-client.reconnects)
}

// Notices of calls failing at once are all kept, up to as many as may wait:
// none drains another's.
func TestNoticesOfCallsFailingAtOnceAreAllKept(t *testing.T) {
	client := &grpcClient{reconnects: make(chan reconnect, reconnectsWaiting)}

	var wg sync.WaitGroup

	for range reconnectsWaiting {
		wg.Add(1)

		go func() {
			defer wg.Done()

			client.notify(reconnect{correlation: uuid.New()})
		}()
	}

	wg.Wait()
	require.Len(t, client.reconnects, reconnectsWaiting)
}
