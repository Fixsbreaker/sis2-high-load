package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"polls-service/internal/kafkabus"
	"polls-service/internal/pgstore"
	"polls-service/internal/redisstore"
	"polls-service/internal/service"
	"polls-service/internal/storage"
	"polls-service/internal/transport/grpcserver"
	"polls-service/internal/transport/restserver"
	"polls-service/internal/worker"
)

const (
	voteQueueCapacity = 10000
	batchFlushEvery   = 500 * time.Millisecond
	// At the 3,000 votes/s peak one 500 ms interval collects 1,500 events. The limit is above
	// that, so the timer triggers the flush and the DB sees the 2 writes/s from SIS #1.
	maxVoteBatchSize = 2000
	shutdownTimeout  = 5 * time.Second
)

func main() {
	grpcAddr := flag.String("grpc-addr", ":9090", "Listen address for the gRPC comparison server")
	restAddr := flag.String("rest-addr", ":8080", "Listen address for the REST / JSON server")
	pgPrimary := flag.String("pg-primary", "", "PostgreSQL primary DSN; empty keeps votes in memory")
	pgReplica := flag.String("pg-replica", "", "PostgreSQL replica DSN for lag-tolerant reads")
	pgPool := flag.Int("pg-pool", 10, "connections per PostgreSQL pool")
	redisAddr := flag.String("redis", "", "Redis address; empty uses the in-memory model of SIS #2")
	kafkaBrokers := flag.String("kafka", "", "Kafka brokers, comma-separated; empty uses the in-process queue. Needs -pg-primary and cmd/worker")
	flag.Parse()
	if *kafkaBrokers != "" && *pgPrimary == "" {
		log.Fatal("-kafka needs -pg-primary: a poll must be in PostgreSQL before the worker stores its votes")
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	// 1. Initialize storage layer (Redis Cluster + PostgreSQL simulation) and 1s L1 Cache
	redisStore := storage.NewMemoryStore()
	l1Cache := storage.NewLocalPollCache(1 * time.Second)

	// PostgreSQL is optional. Writes and exact reads go to the primary, the rest to the replica.
	var sink worker.VoteSink = redisStore
	var durable *pgstore.Store
	if *pgPrimary != "" {
		router := &pgstore.Router{}
		var err error
		if router.Primary, err = pgstore.NewPool(ctx, *pgPrimary, int32(*pgPool)); err != nil {
			log.Fatalf("PostgreSQL primary: %v", err)
		}
		if *pgReplica != "" {
			if router.Replica, err = pgstore.NewPool(ctx, *pgReplica, int32(*pgPool)); err != nil {
				log.Fatalf("PostgreSQL replica: %v", err)
			}
		}
		defer router.Close()
		durable = &pgstore.Store{Router: router}
		sink = pgstore.NewSink(durable)
		log.Printf("[PostgreSQL] connected, replica: %t", router.Replica != nil)
	}

	var live service.LiveStore = redisStore
	if *redisAddr != "" {
		redis, err := redisstore.New(ctx, *redisAddr)
		if err != nil {
			log.Fatalf("Redis: %v", err)
		}
		defer redis.Close()
		live = redis
		log.Printf("[Redis]     connected to %s", *redisAddr)
	}

	// 2. VoteCast events go to Kafka, where cmd/worker consumes them. Without Kafka, an
	// in-process queue and worker stand in for both.
	var publisher service.VotePublisher
	stopWorker := func() {}
	if *kafkaBrokers != "" {
		brokers := strings.Split(*kafkaBrokers, ",")
		if err := kafkabus.EnsureTopic(ctx, brokers, kafkabus.DefaultTopic); err != nil {
			log.Fatalf("Kafka topic: %v", err)
		}
		kafka, err := kafkabus.NewPublisher(ctx, brokers, kafkabus.DefaultTopic)
		if err != nil {
			log.Fatalf("Kafka: %v", err)
		}
		publisher, stopWorker = kafka, kafka.Close
		log.Printf("[Kafka]     publishing to topic %s", kafkabus.DefaultTopic)
	} else {
		batchWorker := worker.NewBatchAggregatorWorker(sink, voteQueueCapacity, batchFlushEvery, maxVoteBatchSize)
		batchWorker.Start()
		publisher, stopWorker = batchWorker, batchWorker.Stop
	}

	// 3. Initialize core PollService (Singleflight + L1 Cache + Atomic Vote Check)
	pollSvc := service.NewPollService(live, l1Cache, publisher)
	if durable != nil {
		pollSvc.UseDurableStore(durable)
	}

	// 4. Start gRPC server
	grpcTransport := grpcserver.NewServer(pollSvc)
	grpcListener, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("gRPC listen error: %v", err)
	}

	// 5. Start REST / JSON server
	restTransport := restserver.NewServer(pollSvc)
	restHTTPServer := &http.Server{
		Addr:              *restAddr,
		Handler:           restTransport.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("[gRPC]      listening on %s", *grpcAddr)
		if err := grpcTransport.Serve(grpcListener); err != nil {
			log.Fatalf("gRPC server error: %v", err)
		}
	}()

	go func() {
		log.Printf("[REST/JSON] listening on %s", *restAddr)
		if err := restHTTPServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("REST server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("Shutting down gRPC and REST servers gracefully...")

	// The order matters: servers first, so no new votes arrive, then the worker drains its queue.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	grpcTransport.Shutdown(shutdownTimeout)
	_ = restHTTPServer.Shutdown(shutdownCtx)
	stopWorker()
	if *kafkaBrokers != "" {
		log.Println("Stopped; votes are stored by cmd/worker")
		return
	}

	if pgSink, ok := sink.(*pgstore.Sink); ok {
		written, batches, lost := pgSink.Stats()
		log.Printf("Stopped: %d votes written to PostgreSQL in %d batches, %d not written", written, batches, lost)
		return
	}
	persistedVotes, batchWrites := redisStore.GetPersistenceStats()
	log.Printf("Stopped: %d votes persisted in %d batch writes", persistedVotes, batchWrites)
}
