// Command failed-discovery-closes-client shows that one failed node discovery
// closes the client for good: the second call never tries again.
package main

import (
	"context"
	"fmt"
	"log"
	"net"

	"github.com/kurrent-io/KurrentDB-Client-Go/kurrentdb"
)

func main() {
	listener, err := net.Listen("tcp", "127.0.0.1:0") // reserved, never serves gRPC
	if err != nil {
		log.Fatal(err)
	}
	defer listener.Close()

	config, err := kurrentdb.ParseConnectionString("kurrentdb://" + listener.Addr().String() +
		"?tls=false&maxDiscoverAttempts=1&gossipTimeout=1&discoveryInterval=100")
	if err != nil {
		log.Fatal(err)
	}

	client, err := kurrentdb.NewClient(config)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	for i := 1; i <= 2; i++ {
		_, err := client.ReadStream(context.Background(), "s", kurrentdb.ReadStreamOptions{}, 1)
		fmt.Println(i, err)
	}
}
