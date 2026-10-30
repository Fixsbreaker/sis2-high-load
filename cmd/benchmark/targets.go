package main

import (
	"context"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"polls-service/api/pollspb"
	"polls-service/internal/client"
	"polls-service/internal/service"
	"polls-service/internal/storage"
	"polls-service/internal/transport/grpcserver"
	"polls-service/internal/transport/restserver"
	"polls-service/internal/worker"
)

const (
	pollTitle     = "Which high-load communication protocol best fits 3,000 voting RPS?"
	pollCreatorID = "550e8400-e29b-41d4-a716-446655440000"
	loopbackAddr  = "127.0.0.1:0"
)

var pollOptions = []string{
	"Option 1: gRPC over HTTP/2 with Binary Protobuf",
	"Option 2: REST over HTTP/1.1 with Text JSON",
	"Option 3: GraphQL over HTTP/2",
	"Option 4: WebSocket Full-Duplex Stream",
	"Option 5: Apache Thrift RPC",
}

type callMetrics = client.CallMetrics

// pollProtocol is what the benchmark needs from a client, so that the
// measuring code is written once and cannot treat the protocols differently.
type pollProtocol interface {
	CreatePoll(ctx context.Context) (string, callMetrics, error)
	CastVote(ctx context.Context, pollID string, userID string, optionID int32) (callMetrics, error)
	GetPoll(ctx context.Context, pollID string, userID string) (callMetrics, error)
}

// targetSpec describes one protocol setup to measure.
type targetSpec struct {
	label       string
	useGRPC     bool
	connections int
}

// benchmarkTarget is a running server with its own storage and a client connected to it.
type benchmarkTarget struct {
	protocol pollProtocol
	store    *storage.MemoryStore
	wire     *countingListener
	stop     func()
}

func newBackend() (*storage.MemoryStore, *service.PollService, *worker.BatchAggregatorWorker) {
	store := storage.NewMemoryStore()
	cache := storage.NewLocalPollCache(1 * time.Second)
	batchWorker := worker.NewBatchAggregatorWorker(store, 20000, 500*time.Millisecond, 2000)
	batchWorker.Start()
	return store, service.NewPollService(store, cache, batchWorker), batchWorker
}

func startTarget(spec targetSpec) (*benchmarkTarget, error) {
	if spec.useGRPC {
		return startGRPCTarget(spec.connections)
	}
	return startRESTTarget(spec.connections)
}

func startGRPCTarget(connections int) (*benchmarkTarget, error) {
	listener, err := newCountingListener()
	if err != nil {
		return nil, err
	}

	store, pollService, batchWorker := newBackend()
	server := grpcserver.NewServer(pollService)
	go func() { _ = server.Serve(listener) }()

	grpcClient, err := client.NewGRPCClient(listener.Addr().String(), client.DefaultRetryPolicy(), connections)
	if err != nil {
		return nil, err
	}

	stop := func() {
		grpcClient.Close()
		server.Shutdown(time.Second)
		batchWorker.Stop()
	}
	return &benchmarkTarget{protocol: grpcProtocol{client: grpcClient}, store: store, wire: listener, stop: stop}, nil
}

func startRESTTarget(connections int) (*benchmarkTarget, error) {
	listener, err := newCountingListener()
	if err != nil {
		return nil, err
	}

	store, pollService, batchWorker := newBackend()
	server := &http.Server{Handler: restserver.NewServer(pollService).Handler()}
	go func() { _ = server.Serve(listener) }()

	baseURL := "http://" + listener.Addr().String()
	restClient := client.NewRESTClient(baseURL, client.DefaultRetryPolicy(), connections)

	stop := func() {
		restClient.Close()
		_ = server.Close()
		batchWorker.Stop()
	}
	return &benchmarkTarget{protocol: restProtocol{client: restClient}, store: store, wire: listener, stop: stop}, nil
}

type grpcProtocol struct {
	client *client.GRPCClient
}

func (p grpcProtocol) CreatePoll(ctx context.Context) (string, callMetrics, error) {
	resp, metrics, err := p.client.CreatePoll(ctx, &pollspb.CreatePollRequest{
		IdempotencyKey: uuid.NewString(),
		CreatorId:      pollCreatorID,
		Title:          pollTitle,
		Options:        pollOptions,
		ExpiresAtUnix:  time.Now().Add(24 * time.Hour).Unix(),
	})
	return resp.GetPollId(), metrics, err
}

func (p grpcProtocol) CastVote(ctx context.Context, pollID string, userID string, optionID int32) (callMetrics, error) {
	_, metrics, err := p.client.CastVote(ctx, &pollspb.CastVoteRequest{
		IdempotencyKey: uuid.NewString(),
		PollId:         pollID,
		UserId:         userID,
		OptionId:       optionID,
	})
	return metrics, err
}

func (p grpcProtocol) GetPoll(ctx context.Context, pollID string, userID string) (callMetrics, error) {
	_, metrics, err := p.client.GetPoll(ctx, &pollspb.GetPollRequest{PollId: pollID, UserId: userID})
	return metrics, err
}

type restProtocol struct {
	client *client.RESTClient
}

func (p restProtocol) CreatePoll(ctx context.Context) (string, callMetrics, error) {
	identity := client.RequestIdentity{UserID: pollCreatorID, IdempotencyKey: uuid.NewString()}
	resp, metrics, err := p.client.CreatePoll(ctx, identity, restserver.CreatePollJSONRequest{
		Title:     pollTitle,
		Options:   pollOptions,
		ExpiresAt: time.Now().Add(24 * time.Hour).UTC().Format(time.RFC3339),
	})
	if err != nil {
		return "", metrics, err
	}
	return resp.PollID, metrics, nil
}

func (p restProtocol) CastVote(ctx context.Context, pollID string, userID string, optionID int32) (callMetrics, error) {
	identity := client.RequestIdentity{UserID: userID, IdempotencyKey: uuid.NewString()}
	_, metrics, err := p.client.CastVote(ctx, identity, pollID, restserver.CastVoteJSONRequest{OptionID: optionID})
	return metrics, err
}

func (p restProtocol) GetPoll(ctx context.Context, pollID string, userID string) (callMetrics, error) {
	_, metrics, err := p.client.GetPoll(ctx, userID, pollID)
	return metrics, err
}

// countingListener counts every byte on the accepted connections, in both directions.
type countingListener struct {
	net.Listener
	bytes atomic.Int64
}

func newCountingListener() (*countingListener, error) {
	listener, err := net.Listen("tcp", loopbackAddr)
	if err != nil {
		return nil, err
	}
	return &countingListener{Listener: listener}, nil
}

func (l *countingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &countingConn{Conn: conn, counter: &l.bytes}, nil
}

func (l *countingListener) total() int64 {
	return l.bytes.Load()
}

type countingConn struct {
	net.Conn
	counter *atomic.Int64
}

func (c *countingConn) Read(buffer []byte) (int, error) {
	n, err := c.Conn.Read(buffer)
	c.counter.Add(int64(n))
	return n, err
}

func (c *countingConn) Write(buffer []byte) (int, error) {
	n, err := c.Conn.Write(buffer)
	c.counter.Add(int64(n))
	return n, err
}
