// Smoke is a program that depends on the Felix module, as a user's does.
//
//	smoke [fixture.json]
//
// With a fixture it connects, publishes and reads the record back. Without one
// it connects to a closed port and expects ErrConnection, which can only happen
// once libfelix has loaded and run.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	felix "github.com/GetFelix/felix/sdks/go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	run := loads
	if len(os.Args) > 1 {
		run = func(ctx context.Context) error { return roundTrip(ctx, os.Args[1]) }
	}
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func loads(ctx context.Context) error {
	client, err := felix.Connect(ctx, felix.Config{Addrs: []string{"127.0.0.1:1"}, Tenant: "smoke", Token: "x"})
	if err == nil {
		client.Close()
		return errors.New("connecting to a closed port succeeded")
	}
	if !errors.Is(err, felix.ErrConnection) {
		return fmt.Errorf("connecting to a closed port: %w", err)
	}
	fmt.Println("libfelix loaded:", err)
	return nil
}

func roundTrip(ctx context.Context, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var fixture struct {
		Addrs     []string `json:"addrs"`
		Tenant    string   `json:"tenant_id"`
		Namespace string   `json:"namespace"`
		Token     string   `json:"token"`
		CAFile    string   `json:"ca_file"`
		Stream    string   `json:"durable_stream"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		return err
	}
	client, err := felix.Connect(ctx, felix.Config{
		Addrs: fixture.Addrs, Tenant: fixture.Tenant, Token: fixture.Token, CAFile: fixture.CAFile,
	})
	if err != nil {
		return err
	}
	defer client.Close()
	stream := client.Stream(fixture.Tenant, fixture.Namespace, fixture.Stream)
	sub, err := stream.SubscribeShard(ctx, 0)
	if err != nil {
		return err
	}
	defer sub.Close()

	result, err := stream.Publish(ctx, []byte("smoke"))
	if err != nil {
		return err
	}
	offset, _ := result.Offset()
	for event, err := range sub.Events(ctx) {
		if err != nil {
			return err
		}
		if at, _ := event.Offset(); at == offset && string(event.Payload) == "smoke" {
			fmt.Println("round trip ok at offset", offset)
			return nil
		}
	}
	return errors.New("the published record did not come back")
}
