package felix_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	felix "github.com/GetFelix/felix/sdks/go"
)

// The examples have no "Output" comment, because they need a broker.
// TestExamples runs them against the fake library.

func Example() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := felix.Connect(ctx, felix.Config{
		Addrs:  []string{"127.0.0.1:5000"},
		Tenant: "t1",
		Token:  "a Felix token",
	})
	if err != nil {
		log.Print(err)
		return
	}
	defer client.Close()
	events := client.Stream("t1", "default", "events")

	// Subscribe before publishing: a subscription starts at the stream's end.
	sub, err := events.Subscribe(ctx)
	if err != nil {
		log.Print(err)
		return
	}
	defer sub.Close()

	if _, err := events.Publish(ctx, []byte("hello")); err != nil {
		log.Print(err)
		return
	}
	event, err := sub.Next(ctx)
	if err != nil {
		log.Print(err)
		return
	}
	fmt.Printf("shard %d: %s\n", event.Shard, event.Payload)
}

func ExampleStream_PublishIf() {
	ctx := context.Background()
	client, err := felix.Connect(ctx, felix.Config{Addrs: []string{"127.0.0.1:5000"}, Tenant: "t1", Token: "a Felix token"})
	if err != nil {
		log.Print(err)
		return
	}
	defer client.Close()
	steps := client.Stream("t1", "default", "steps")

	last, err := steps.Publish(ctx, []byte("step 4"))
	if err != nil {
		log.Print(err)
		return
	}
	offset, _ := last.Offset()

	// Of two writers that both saw step 4 last, one is refused.
	for _, writer := range []string{"a", "b"} {
		_, written, err := steps.PublishIf(ctx, [][]byte{[]byte("step 5 by " + writer)}, offset+1)
		if err != nil {
			log.Print(err)
			return
		}
		fmt.Println(writer, written)
	}
}

func ExampleProducer() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := felix.Connect(ctx, felix.Config{Addrs: []string{"127.0.0.1:5000"}, Tenant: "t1", Token: "a Felix token"})
	if err != nil {
		log.Print(err)
		return
	}
	defer client.Close()
	producer, err := client.OpenProducer(ctx)
	if err != nil {
		log.Print(err)
		return
	}
	defer producer.Close()
	payments := client.Stream("t1", "default", "payments")

	// Both are in flight together, and are written in this order.
	var pending []*felix.Handed
	for _, payment := range []string{"charge 7", "charge 9"} {
		handed, err := producer.HandOffBatch(ctx, payments, [][]byte{[]byte(payment)})
		if err != nil {
			log.Print(err)
			return
		}
		defer handed.Close()
		pending = append(pending, handed)
	}
	for _, handed := range pending {
		if _, err := handed.Wait(ctx); err != nil {
			log.Print(err)
			return
		}
		fmt.Println("written")
	}
	if err := producer.Shutdown(ctx); err != nil {
		log.Print(err)
	}
}

func ExampleSubscription_Positions() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := felix.Connect(ctx, felix.Config{Addrs: []string{"127.0.0.1:5000"}, Tenant: "t1", Token: "a Felix token"})
	if err != nil {
		log.Print(err)
		return
	}
	defer client.Close()
	orders := client.Stream("t1", "default", "orders")
	if _, err := orders.PublishBatch(ctx, [][]byte{[]byte("one"), []byte("two")}); err != nil {
		log.Print(err)
		return
	}

	// Reads one event and stops, as a program that restarts does.
	var saved felix.Positions
	for range 2 {
		sub, err := orders.Subscribe(ctx, felix.ResumeFrom(saved), felix.StartEarliest())
		if err != nil {
			log.Print(err)
			return
		}
		event, err := sub.Next(ctx)
		if err != nil {
			sub.Close()
			log.Print(err)
			return
		}
		fmt.Printf("%s\n", event.Payload)
		saved = sub.Positions()
		sub.Close()
	}
}

func ExampleGroup() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := felix.Connect(ctx, felix.Config{Addrs: []string{"127.0.0.1:5000"}, Tenant: "t1", Token: "a Felix token"})
	if err != nil {
		log.Print(err)
		return
	}
	defer client.Close()
	jobs := client.Stream("t1", "default", "jobs")
	group := jobs.Group("workers")
	if _, err := group.Create(ctx, felix.StartEarliest()); err != nil {
		log.Print(err)
		return
	}
	if _, err := jobs.Publish(ctx, []byte("resize 42.png")); err != nil {
		log.Print(err)
		return
	}

	reader, err := group.Open(ctx)
	if err != nil {
		log.Print(err)
		return
	}
	defer reader.Close()
	records, err := reader.Poll(ctx, 10)
	if err != nil {
		log.Print(err)
		return
	}
	for _, record := range records {
		fmt.Printf("%s\n", record.Payload)
		if err := group.Ack(ctx, record); err != nil {
			log.Print(err) // The record can be handed out again.
		}
	}
}

func ExampleCache_PutIfVersion() {
	ctx := context.Background()
	client, err := felix.Connect(ctx, felix.Config{Addrs: []string{"127.0.0.1:5000"}, Tenant: "t1", Token: "a Felix token"})
	if err != nil {
		log.Print(err)
		return
	}
	defer client.Close()
	settings := client.Cache("t1", "default", "settings")
	if err := settings.Put(ctx, "limit", []byte("10"), 0); err != nil {
		log.Print(err)
		return
	}
	_, version, _, err := settings.GetVersion(ctx, "limit")
	if err != nil {
		log.Print(err)
		return
	}
	// The second write is refused, because the first one changed the version.
	for _, limit := range []string{"20", "30"} {
		write, err := settings.PutIfVersion(ctx, "limit", []byte(limit), 0, version)
		if err != nil {
			log.Print(err)
			return
		}
		fmt.Println(limit, write.Applied)
	}
}

func ExampleStream_Commit() {
	ctx := context.Background()
	client, err := felix.Connect(ctx, felix.Config{Addrs: []string{"127.0.0.1:5000"}, Tenant: "t1", Token: "a Felix token"})
	if err != nil {
		log.Print(err)
		return
	}
	defer client.Close()
	shipments := client.Stream("t1", "default", "shipments")

	// The event and the new state are written together or not at all.
	order := felix.EntityKey([]byte("order-42"))
	if _, err := shipments.Commit(ctx, order, felix.Commit{
		Event:   []byte("order 42 shipped"),
		Changes: []felix.StateChange{felix.PutState("status", []byte("shipped"))},
	}); err != nil {
		log.Print(err)
		return
	}
	status, err := shipments.State(ctx, order, "status")
	if err != nil {
		log.Print(err)
		return
	}
	fmt.Printf("%s\n", status.Value)
}

func ExampleError_Retry() {
	ctx := context.Background()
	client, err := felix.Connect(ctx, felix.Config{Addrs: []string{"127.0.0.1:5000"}, Tenant: "t1", Token: "a Felix token"})
	if err != nil {
		log.Print(err)
		return
	}
	defer client.Close()

	_, err = client.Stream("t1", "default", "missing").Publish(ctx, []byte("hello"))
	var e *felix.Error
	if errors.As(err, &e) {
		class, _ := e.Retry()
		fmt.Println(errors.Is(err, felix.ErrNotFound), class)
	}
}
