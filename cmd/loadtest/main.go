// Command loadtest drives the whole running stack through REST: votes and result reads at
// fixed rates. Then it checks that PostgreSQL holds exactly the votes that were acknowledged.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type stats struct {
	mu      sync.Mutex
	samples []time.Duration
	failed  int
	example string
}

func (s *stats) add(d time.Duration, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.failed++
		s.example = err.Error()
		return
	}
	s.samples = append(s.samples, d)
}

func (s *stats) print(name string, window time.Duration) {
	slices.Sort(s.samples)
	at := func(p float64) float64 {
		if len(s.samples) == 0 {
			return 0
		}
		return float64(s.samples[max(int(math.Ceil(p/100*float64(len(s.samples))))-1, 0)]) / 1e6
	}
	fmt.Printf("%-6s ok=%-7d failed=%-5d %8.0f/s  p50=%.2f ms  p95=%.2f ms  p99=%.2f ms  max=%.1f ms\n",
		name, len(s.samples), s.failed, float64(len(s.samples))/window.Seconds(), at(50), at(95), at(99), at(100))
	if s.failed > 0 {
		fmt.Println("       last failure:", s.example)
	}
}

var client = &http.Client{
	Timeout:   2 * time.Second,
	Transport: &http.Transport{MaxIdleConns: 600, MaxIdleConnsPerHost: 600},
}

func call(method, url, user, body string, want int) ([]byte, error) {
	req, err := http.NewRequest(method, url, bytes.NewBufferString(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("X-User-ID", user)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode != want {
		err = fmt.Errorf("HTTP %d: %s", resp.StatusCode, data)
	}
	return data, err
}

// offer starts op at a fixed rate. Latency counts from the planned start.
func offer(rate, workers int, window time.Duration, result *stats, op func() error) {
	jobs := make(chan time.Time, rate*2)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for planned := range jobs {
				err := op()
				result.add(time.Since(planned), err)
			}
		}()
	}
	start, interval := time.Now(), time.Second/time.Duration(rate)
	for i := range int(window / interval) {
		planned := start.Add(time.Duration(i) * interval)
		if wait := time.Until(planned); wait > 0 {
			time.Sleep(wait)
		}
		select {
		case jobs <- planned:
		default:
			result.add(0, fmt.Errorf("load generator backlog full"))
		}
	}
	close(jobs)
	wg.Wait()
}

func main() {
	url := flag.String("url", "http://127.0.0.1:8080", "REST server")
	dsn := flag.String("pg", "postgres://postgres@127.0.0.1:55432/polls_app?sslmode=disable", "PostgreSQL, to verify the result")
	voteRate := flag.Int("votes", 3000, "votes per second (SIS #1 peak)")
	readRate := flag.Int("reads", 15000, "result reads per second (SIS #1: 15,000-30,000)")
	pollCount := flag.Int("polls", 1000, "polls to create")
	window := flag.Duration("duration", 30*time.Second, "test length")
	flag.Parse()
	ctx := context.Background()

	polls := make([]string, *pollCount)
	for i := range polls {
		data, err := call("POST", *url+"/v1/polls", "loadtest", `{"title":"load","options":["A","B","C","D","E"]}`, http.StatusCreated)
		if err != nil {
			log.Fatalf("create poll: %v", err)
		}
		var created struct {
			PollID string `json:"poll_id"`
		}
		if err := json.Unmarshal(data, &created); err != nil {
			log.Fatal(err)
		}
		polls[i] = created.PollID
	}

	votes, reads := &stats{}, &stats{}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		offer(*voteRate, 200, *window, votes, func() error {
			_, err := call("POST", *url+"/v1/polls/"+polls[rand.IntN(len(polls))]+"/vote", uuid.NewString(),
				fmt.Sprintf(`{"option_id":%d}`, 1+rand.IntN(5)), http.StatusOK)
			return err
		})
	}()
	go func() {
		defer wg.Done()
		offer(*readRate, 300, *window, reads, func() error {
			_, err := call("GET", *url+"/v1/polls/"+polls[rand.IntN(len(polls))], "reader", "", http.StatusOK)
			return err
		})
	}()
	wg.Wait()
	loadEnded := time.Now()
	votes.print("votes", *window)
	reads.print("reads", *window)

	conn, err := pgx.Connect(ctx, *dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close(ctx)
	acknowledged := len(votes.samples)
	var rows, counters int
	for {
		if err := conn.QueryRow(ctx, `SELECT (SELECT count(*) FROM votes WHERE poll_id = ANY($1::uuid[])),
			(SELECT coalesce(sum(total_votes), 0) FROM polls WHERE poll_id = ANY($1::uuid[]))`, polls).Scan(&rows, &counters); err != nil {
			log.Fatal(err)
		}
		if rows >= acknowledged || time.Since(loadEnded) > 30*time.Second {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	fmt.Printf("PostgreSQL: %d vote rows, counters sum %d, acknowledged by the service %d; checked %.1f s after the load ended\n",
		rows, counters, acknowledged, time.Since(loadEnded).Seconds())
	// A failed request may still have been counted, so the database may hold more, never less.
	if rows < acknowledged || counters != rows || (votes.failed == 0 && rows != acknowledged) {
		log.Fatal("MISMATCH")
	}
	fmt.Println("OK: no acknowledged vote is missing")
}
