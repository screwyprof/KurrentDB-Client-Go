// Shows that a call whose stream already failed with Unavailable waits in the client for a whole node discovery
// that another call started, before it returns its error.
//
// The program puts a TCP proxy in front of a local single-node KurrentDB, so it can cut the connection:
//  1. Open two subscriptions through the proxy.
//  2. Cut every proxied connection. From then on the proxy accepts connections but never forwards them, like a
//     node that is down behind a load balancer.
//  3. Read the first subscription: it drops with Unavailable, and the client marks its connection for
//     rediscovery.
//  4. Start a read with a 1 s deadline. It starts a discovery: 10 attempts of gossipTimeout=1 s each. The read
//     itself returns after its 1 s deadline.
//  5. Read the second subscription. Its stream failed in step 2, so the error is already there, but Recv
//     returns only when the discovery from step 4 ends, about 11 s later.
//
// Run: go run . [-target localhost:2113]
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	"github.com/kurrent-io/KurrentDB-Client-Go/kurrentdb"
)

func main() {
	target := flag.String("target", "localhost:2113", "host:port of a single-node KurrentDB without TLS")
	flag.Parse()

	p, err := startProxy(*target)
	if err != nil {
		log.Fatal(err)
	}

	config, err := kurrentdb.ParseConnectionString("kurrentdb://" + p.listener.Addr().String() +
		"?tls=false&maxDiscoverAttempts=10&gossipTimeout=1&discoveryInterval=100")
	if err != nil {
		log.Fatal(err)
	}
	config.Logger = kurrentdb.NoopLogging()

	client, err := kurrentdb.NewClient(config)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	first, err := client.SubscribeToAll(context.Background(), kurrentdb.SubscribeToAllOptions{From: kurrentdb.End{}})
	if err != nil {
		log.Fatal(err)
	}
	second, err := client.SubscribeToAll(context.Background(), kurrentdb.SubscribeToAllOptions{From: kurrentdb.End{}})
	if err != nil {
		log.Fatal(err)
	}
	time.Sleep(500 * time.Millisecond)

	p.cut()

	elapsed, err := waitForDrop(first)
	fmt.Printf("first subscription: Recv returned the drop after %v: %v\n", elapsed.Round(time.Millisecond), err)

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		start := time.Now()
		_, err := client.ReadStream(ctx, "any-stream", kurrentdb.ReadStreamOptions{}, 1)
		fmt.Printf("read with a 1s deadline: returned after %v: %v\n", time.Since(start).Round(time.Millisecond), err)
	}()
	time.Sleep(200 * time.Millisecond)

	elapsed, err = waitForDrop(second)
	fmt.Printf("second subscription: Recv returned the drop after %v: %v\n", elapsed.Round(time.Millisecond), err)
}

// waitForDrop reads until the subscription drops. It returns how long the Recv call that dropped took.
func waitForDrop(sub *kurrentdb.Subscription) (time.Duration, error) {
	for {
		start := time.Now()
		if event := sub.Recv(); event.SubscriptionDropped != nil {
			return time.Since(start), event.SubscriptionDropped.Error
		}
	}
}

type proxy struct {
	listener net.Listener
	target   string

	mu        sync.Mutex
	blackhole bool
	conns     []net.Conn
}

func startProxy(target string) (*proxy, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &proxy{listener: listener, target: target}
	go p.serve()
	return p, nil
}

func (p *proxy) serve() {
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		p.conns = append(p.conns, conn)
		blackhole := p.blackhole
		p.mu.Unlock()
		if !blackhole {
			go p.forward(conn)
		}
		// In blackhole mode the connection stays open and nothing is ever forwarded.
	}
}

func (p *proxy) forward(conn net.Conn) {
	upstream, err := net.Dial("tcp", p.target)
	if err != nil {
		_ = conn.Close()
		return
	}
	p.mu.Lock()
	p.conns = append(p.conns, upstream)
	p.mu.Unlock()
	go func() {
		_, _ = io.Copy(upstream, conn)
		_ = upstream.Close()
	}()
	_, _ = io.Copy(conn, upstream)
	_ = conn.Close()
}

// cut closes every open connection and switches the proxy to blackhole mode.
func (p *proxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.blackhole = true
	for _, conn := range p.conns {
		_ = conn.Close()
	}
	p.conns = nil
}
