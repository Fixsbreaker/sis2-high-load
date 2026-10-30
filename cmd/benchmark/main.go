// Command benchmark compares the REST/JSON API from SIS #1 with gRPC over real loopback TCP.
//
// Rules that keep the comparison fair:
//   - Both protocols call the same PollService, including its simulated Redis round trips.
//   - The REST connection pool is as large as the number of workers, so requests never
//     queue inside the client. Latency is therefore not inflated by the pool size.
//   - Closed-loop runs show the maximum throughput; open-loop runs show latency at the
//     target rate from SIS #1, measured from the planned send time (no coordinated omission).
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

const (
	payloadSampleCalls = 200
	settleTime         = 50 * time.Millisecond
)

// runConfig holds the command-line settings of one benchmark run.
type runConfig struct {
	concurrency int
	stageTime   time.Duration
	targetRate  int
}

// loadResult is the outcome of one load stage.
type loadResult struct {
	protocol   string
	operation  string
	elapsed    time.Duration
	latencies  []time.Duration
	failures   int
	retries    int
	dbWritesPS float64
}

// payloadResult holds the bytes per call of one operation.
type payloadResult struct {
	protocol  string
	operation string
	reqBody   int
	respBody  int
	wireBytes int64
}

func main() {
	concurrency := flag.Int("concurrency", 50, "Number of workers in closed-loop stages")
	stageTime := flag.Duration("stage-time", 5*time.Second, "Duration of each load stage")
	targetRate := flag.Int("rate", 3000, "Requests per second in open-loop stages (SIS #1 voting peak)")
	flag.Parse()

	config := runConfig{concurrency: *concurrency, stageTime: *stageTime, targetRate: *targetRate}
	ctx := context.Background()

	restLabel := fmt.Sprintf("REST/HTTP-1.1 (%d conns)", config.concurrency)
	targets := []targetSpec{
		{label: restLabel, useGRPC: false, connections: config.concurrency},
		{label: "gRPC/HTTP-2 (1 conn)", useGRPC: true, connections: 1},
		{label: "gRPC/HTTP-2 (8 conns)", useGRPC: true, connections: 8},
	}

	var payloads []payloadResult
	var closedLoop []loadResult
	var openLoop []loadResult

	for _, spec := range targets {
		target, err := startTarget(spec)
		if err != nil {
			log.Fatalf("start %s: %v", spec.label, err)
		}

		pollID, err := warmUp(ctx, target, config.concurrency)
		if err != nil {
			log.Fatalf("warm up %s: %v", spec.label, err)
		}

		payloads = append(payloads, measurePayloads(ctx, spec.label, target, pollID)...)

		closedVotes := newVoteStage(target, pollID)
		closedReads := readStage{protocol: target.protocol, pollID: pollID}
		openVotes := newVoteStage(target, pollID)
		openReads := readStage{protocol: target.protocol, pollID: pollID}

		closedVoteResult := runClosedLoop(ctx, spec.label, "CastVote", closedVotes, config)
		closedReadResult := runClosedLoop(ctx, spec.label, "GetPoll", closedReads, config)
		closedLoop = append(closedLoop, closedVoteResult, closedReadResult)

		_, writesBefore := target.store.GetPersistenceStats()
		openVoteResult := runOpenLoop(ctx, spec.label, "CastVote", openVotes, config)
		_, writesAfter := target.store.GetPersistenceStats()
		openVoteResult.dbWritesPS = float64(writesAfter-writesBefore) / openVoteResult.elapsed.Seconds()

		openReadResult := runOpenLoop(ctx, spec.label, "GetPoll", openReads, config)
		openLoop = append(openLoop, openVoteResult, openReadResult)

		target.stop()
	}

	printPayloads(payloads)
	printLoad("CLOSED LOOP: maximum throughput", closedLoop, false)
	printLoad(fmt.Sprintf("OPEN LOOP: %d requests/s", config.targetRate), openLoop, true)
}

// warmUp creates the benchmark poll and opens every connection, so that connection setup
// is not counted in any later measurement.
func warmUp(ctx context.Context, target *benchmarkTarget, concurrency int) (string, error) {
	pollID, _, err := target.protocol.CreatePoll(ctx)
	if err != nil {
		return "", err
	}

	var wg sync.WaitGroup
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = target.protocol.GetPoll(ctx, pollID, "warm-up")
		}()
	}
	wg.Wait()
	return pollID, nil
}

// measurePayloads reports body sizes and the real bytes on the TCP connection per call:
// HTTP headers or HPACK, HTTP/2 frames and gRPC trailers included, TCP/IP headers excluded.
func measurePayloads(
	ctx context.Context,
	label string,
	target *benchmarkTarget,
	pollID string,
) []payloadResult {
	createPolls := createStage{protocol: target.protocol}
	votes := newVoteStage(target, pollID)
	reads := readStage{protocol: target.protocol, pollID: pollID}

	return []payloadResult{
		samplePayload(ctx, label, "CreatePoll", target, createPolls),
		samplePayload(ctx, label, "CastVote", target, votes),
		samplePayload(ctx, label, "GetPoll", target, reads),
	}
}

func samplePayload(
	ctx context.Context,
	label string,
	operation string,
	target *benchmarkTarget,
	stage loadStage,
) payloadResult {
	result := payloadResult{protocol: label, operation: operation}
	bytesBefore := target.wire.total()

	for i := range payloadSampleCalls {
		metrics, err := stage.call(ctx, int64(i))
		if err != nil {
			log.Fatalf("%s %s: %v", label, operation, err)
		}
		result.reqBody = metrics.RequestBytes
		result.respBody = metrics.ResponseBytes
	}

	time.Sleep(settleTime) // let the last frames reach the counter
	result.wireBytes = (target.wire.total() - bytesBefore) / payloadSampleCalls
	return result
}

// loadStage performs one request of a stage; sequence makes user IDs unique within the stage.
type loadStage interface {
	call(ctx context.Context, sequence int64) (callMetrics, error)
}

type createStage struct {
	protocol pollProtocol
}

func (s createStage) call(ctx context.Context, _ int64) (callMetrics, error) {
	_, metrics, err := s.protocol.CreatePoll(ctx)
	return metrics, err
}

// voteStage gives its voters a fresh prefix, so one stage never repeats the voters of another:
// a repeated voter would take the cheaper "already voted" path and skew the measurement.
type voteStage struct {
	protocol pollProtocol
	pollID   string
	stageID  string
}

func newVoteStage(target *benchmarkTarget, pollID string) voteStage {
	return voteStage{protocol: target.protocol, pollID: pollID, stageID: uuid.NewString()}
}

func (s voteStage) call(ctx context.Context, sequence int64) (callMetrics, error) {
	userID := fmt.Sprintf("voter-%s-%d", s.stageID, sequence)
	return s.protocol.CastVote(ctx, s.pollID, userID, int32(sequence%5)+1)
}

type readStage struct {
	protocol pollProtocol
	pollID   string
}

func (s readStage) call(ctx context.Context, sequence int64) (callMetrics, error) {
	userID := fmt.Sprintf("reader-%d", sequence%1000)
	return s.protocol.GetPoll(ctx, s.pollID, userID)
}

// runClosedLoop lets every worker send its next request as soon as the previous one returns.
func runClosedLoop(
	ctx context.Context,
	label string,
	operation string,
	stage loadStage,
	config runConfig,
) loadResult {
	var sequence atomic.Int64
	collector := newLoadCollector(label, operation)
	deadline := time.Now().Add(config.stageTime)
	start := time.Now()

	var wg sync.WaitGroup
	for range config.concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				requestStart := time.Now()
				metrics, err := stage.call(ctx, sequence.Add(1))
				collector.record(time.Since(requestStart), metrics, err)
			}
		}()
	}
	wg.Wait()

	return collector.result(time.Since(start))
}

// runOpenLoop sends requests on a fixed schedule, however long earlier requests take.
// Latency counts from the planned send time, so a stalled server cannot hide its queue.
func runOpenLoop(
	ctx context.Context,
	label string,
	operation string,
	stage loadStage,
	config runConfig,
) loadResult {
	totalRequests := int(config.stageTime.Seconds() * float64(config.targetRate))
	interval := time.Second / time.Duration(config.targetRate)
	collector := newLoadCollector(label, operation)
	start := time.Now()

	var wg sync.WaitGroup
	for i := range totalRequests {
		plannedStart := start.Add(time.Duration(i) * interval)
		time.Sleep(time.Until(plannedStart))

		wg.Add(1)
		go func(sequence int64) {
			defer wg.Done()
			metrics, err := stage.call(ctx, sequence)
			collector.record(time.Since(plannedStart), metrics, err)
		}(int64(i))
	}
	wg.Wait()

	return collector.result(time.Since(start))
}

type loadCollector struct {
	mu   sync.Mutex
	data loadResult
}

func newLoadCollector(label string, operation string) *loadCollector {
	return &loadCollector{data: loadResult{protocol: label, operation: operation}}
}

func (c *loadCollector) record(latency time.Duration, metrics callMetrics, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.data.latencies = append(c.data.latencies, latency)
	if err != nil {
		c.data.failures++
	}
	if metrics.Attempts > 1 {
		c.data.retries += metrics.Attempts - 1
	}
}

func (c *loadCollector) result(elapsed time.Duration) loadResult {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.data.elapsed = elapsed
	slices.Sort(c.data.latencies)
	return c.data
}

func percentile(sorted []time.Duration, fraction float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := int(float64(len(sorted)-1) * fraction)
	return sorted[index]
}

func printPayloads(results []payloadResult) {
	fmt.Println("PAYLOAD per call (body = serialized message, wire = all bytes on the TCP connection)")
	fmt.Printf("%-24s | %-10s | %9s | %9s | %9s\n", "Protocol", "Operation", "Req body", "Resp body", "Wire")
	for _, r := range results {
		fmt.Printf("%-24s | %-10s | %7d B | %7d B | %7d B\n",
			r.protocol, r.operation, r.reqBody, r.respBody, r.wireBytes)
	}
	fmt.Println()
}

func printLoad(title string, results []loadResult, showDBWrites bool) {
	fmt.Println(title)
	fmt.Printf("%-24s | %-9s | %9s | %9s | %9s | %9s | %6s | %7s | %s\n",
		"Protocol", "Operation", "RPS", "p50", "p95", "p99", "Failed", "Retries", "DB writes/s")
	for _, r := range results {
		dbWrites := "-"
		if showDBWrites && r.dbWritesPS > 0 {
			dbWrites = fmt.Sprintf("%.1f", r.dbWritesPS)
		}
		rps := float64(len(r.latencies)) / r.elapsed.Seconds()
		fmt.Printf("%-24s | %-9s | %9.0f | %9s | %9s | %9s | %6d | %7d | %s\n",
			r.protocol, r.operation, rps,
			formatDuration(percentile(r.latencies, 0.50)),
			formatDuration(percentile(r.latencies, 0.95)),
			formatDuration(percentile(r.latencies, 0.99)),
			r.failures, r.retries, dbWrites)
	}
	fmt.Println()
}

func formatDuration(d time.Duration) string {
	if d < time.Millisecond {
		return fmt.Sprintf("%.0f µs", float64(d.Nanoseconds())/1e3)
	}
	return fmt.Sprintf("%.2f ms", float64(d.Nanoseconds())/1e6)
}
