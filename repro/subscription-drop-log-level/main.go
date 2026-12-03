// Ends two subscriptions the way a caller does, one by cancelling its context and one by Close, and prints
// every line the client logs at error level.
//
// Run against a local single-node KurrentDB: go run . [-connection kurrentdb://localhost:2113?tls=false]
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/kurrent-io/KurrentDB-Client-Go/kurrentdb"
)

func main() {
	connection := flag.String("connection", "kurrentdb://localhost:2113?tls=false", "connection string")
	flag.Parse()

	config, err := kurrentdb.ParseConnectionString(*connection)
	if err != nil {
		log.Fatal(err)
	}
	config.Logger = func(level kurrentdb.LogLevel, format string, args ...any) {
		if level == kurrentdb.LogError {
			fmt.Printf("  logged [%s] %s\n", level, fmt.Sprintf(format, args...))
		}
	}

	client, err := kurrentdb.NewClient(config)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	fmt.Println("1. cancel the subscription's context")
	ctx, cancel := context.WithCancel(context.Background())
	sub, err := client.SubscribeToAll(ctx, kurrentdb.SubscribeToAllOptions{From: kurrentdb.End{}})
	if err != nil {
		log.Fatal(err)
	}
	time.AfterFunc(300*time.Millisecond, cancel)
	waitForDrop(sub)

	fmt.Println("2. Close the subscription")
	sub, err = client.SubscribeToAll(context.Background(), kurrentdb.SubscribeToAllOptions{From: kurrentdb.End{}})
	if err != nil {
		log.Fatal(err)
	}
	time.AfterFunc(300*time.Millisecond, func() { _ = sub.Close() })
	waitForDrop(sub)
}

func waitForDrop(sub *kurrentdb.Subscription) {
	for {
		if event := sub.Recv(); event.SubscriptionDropped != nil {
			fmt.Printf("  SubscriptionDropped.Error: %v\n", event.SubscriptionDropped.Error)
			return
		}
	}
}
