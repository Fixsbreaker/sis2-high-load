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
	"syscall"
	"time"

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
	flag.Parse()

	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	// 1. Initialize storage layer (Redis Cluster + PostgreSQL simulation) and 1s L1 Cache
	redisStore := storage.NewMemoryStore()
	l1Cache := storage.NewLocalPollCache(1 * time.Second)

	// 2. Initialize Kafka -> Batch Aggregator Worker (pulls batches every 500ms, 2 times/sec)
	batchWorker := worker.NewBatchAggregatorWorker(redisStore, voteQueueCapacity, batchFlushEvery, maxVoteBatchSize)
	batchWorker.Start()

	// 3. Initialize core PollService (Singleflight + L1 Cache + Atomic Vote Check)
	pollSvc := service.NewPollService(redisStore, l1Cache, batchWorker)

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
	batchWorker.Stop()

	persistedVotes, batchWrites := redisStore.GetPersistenceStats()
	log.Printf("Stopped: %d votes persisted in %d batch writes", persistedVotes, batchWrites)
}
