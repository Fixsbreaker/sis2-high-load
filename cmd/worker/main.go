// Command worker is the Batch Aggregator Worker of SIS #1: it consumes VoteCast events from
// Kafka and writes them to PostgreSQL in batches.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"polls-service/internal/kafkabus"
	"polls-service/internal/pgstore"
)

func main() {
	brokers := flag.String("kafka", "127.0.0.1:59092", "Kafka brokers, comma-separated")
	dsn := flag.String("pg-primary", "postgres://postgres@127.0.0.1:55432/polls_app?sslmode=disable", "PostgreSQL primary DSN")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgstore.NewPool(ctx, *dsn, 4)
	if err != nil {
		log.Fatalf("PostgreSQL: %v", err)
	}
	defer pool.Close()
	sink := pgstore.NewSink(&pgstore.Store{Router: &pgstore.Router{Primary: pool}})

	list := strings.Split(*brokers, ",")
	if err := kafkabus.EnsureTopic(ctx, list, kafkabus.DefaultTopic); err != nil {
		log.Fatalf("Kafka topic: %v", err)
	}
	log.Printf("[Worker] consuming %s as group %s", kafkabus.DefaultTopic, kafkabus.DefaultGroup)
	err = kafkabus.Consume(ctx, kafkabus.ConsumerConfig{
		Brokers: list, Topic: kafkabus.DefaultTopic, Group: kafkabus.DefaultGroup,
		MaxBatch: 2000, MaxWait: 500 * time.Millisecond, // SIS #1: a batch every 500 ms
	}, sink)
	written, batches, rejected := sink.Stats()
	log.Printf("[Worker] stopped: %d new votes in %d batches, %d rejected", written, batches, rejected)
	if err != nil {
		log.Fatalf("[Worker] %v", err)
	}
}
