package service

import (
	"context"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"

	"polls-service/internal/domain"
	"polls-service/internal/storage"
	"polls-service/internal/worker"
)

// PollService implements both the "Poll Read Svc (L1 Cache + Singleflight)" and the
// "Voting Svc (Atomic Check + Async Kafka Event)" from the SIS #1 architecture diagram.
type PollService struct {
	redisStore   *storage.MemoryStore
	l1Cache      *storage.LocalPollCache
	requestGroup singleflight.Group
	batchWorker  *worker.BatchAggregatorWorker
	l1Hits       atomic.Int64
	l1Misses     atomic.Int64
	redisFetches atomic.Int64
}

// Simulated network round trips to Redis. The store lives in process memory, so without them
// an operation would cost nothing. They sit below the transport layer, so REST and gRPC pay
// exactly the same price and neither protocol gains from them.
const (
	simulatedVoteRTT = 400 * time.Microsecond
	simulatedReadRTT = 300 * time.Microsecond
)

// NewPollService wires together the L1 Cache, Singleflight deduplicator, Redis Store, and Kafka Batch Worker.
func NewPollService(
	redisStore *storage.MemoryStore,
	l1Cache *storage.LocalPollCache,
	batchWorker *worker.BatchAggregatorWorker,
) *PollService {
	return &PollService{
		redisStore:  redisStore,
		l1Cache:     l1Cache,
		batchWorker: batchWorker,
	}
}

// CreatePoll validates and creates a new poll (FR #1).
// Supports idempotency via IdempotencyKey so client retries never create duplicate polls.
func (s *PollService) CreatePoll(ctx context.Context, input domain.CreatePollInput) (domain.Poll, error) {
	if err := ctx.Err(); err != nil {
		return domain.Poll{}, err
	}

	now := time.Now().UTC()
	if err := validateCreatePoll(input, now); err != nil {
		return domain.Poll{}, err
	}

	expiresAt := input.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = now.Add(24 * time.Hour)
	}

	pollID := uuid.NewString()
	pollOptions := make([]domain.PollOption, len(input.Options))
	for idx, rawText := range input.Options {
		optionID := int32(idx + 1)
		pollOptions[idx] = domain.PollOption{
			OptionID:  optionID,
			PollID:    pollID,
			Text:      strings.TrimSpace(rawText),
			Position:  int16(idx + 1),
			VoteCount: 0,
		}
	}

	newPoll := domain.Poll{
		PollID:     pollID,
		CreatorID:  input.CreatorID,
		Title:      strings.TrimSpace(input.Title),
		Status:     domain.PollStatusActive,
		CreatedAt:  now,
		ExpiresAt:  expiresAt,
		TotalVotes: 0,
		Options:    pollOptions,
	}

	savedPoll, err := s.redisStore.CreatePoll(newPoll, input.IdempotencyKey)
	if err != nil {
		return domain.Poll{}, err
	}
	s.l1Cache.Set(savedPoll)
	return savedPoll, nil
}

func validateCreatePoll(input domain.CreatePollInput, now time.Time) error {
	title := strings.TrimSpace(input.Title)
	if title == "" || utf8.RuneCountInString(title) > domain.MaxTitleLength {
		return domain.ErrInvalidPollInput
	}
	if input.CreatorID == "" || len(input.CreatorID) > domain.MaxIdentifierSize {
		return domain.ErrInvalidPollInput
	}
	if len(input.Options) < domain.MinPollOptions || len(input.Options) > domain.MaxPollOptions {
		return domain.ErrInvalidPollInput
	}
	for _, option := range input.Options {
		text := strings.TrimSpace(option)
		if text == "" || utf8.RuneCountInString(text) > domain.MaxOptionLength {
			return domain.ErrInvalidPollInput
		}
	}
	if !input.ExpiresAt.IsZero() && !input.ExpiresAt.After(now) {
		return domain.ErrInvalidPollInput
	}
	return nil
}

// CastVote executes an atomic vote check in Redis and emits an async VoteCast event to the batch worker (FR #2).
// Strict rule: 1 vote per user per poll.
//   - Same option selected again -> handled idempotently (returns current counts without incrementing).
//   - Different option selected -> rejected with ErrDuplicateConflict.
func (s *PollService) CastVote(ctx context.Context, input domain.CastVoteInput) (domain.CastVoteOutput, error) {
	if err := ctx.Err(); err != nil {
		return domain.CastVoteOutput{}, err
	}

	if input.PollID == "" || input.UserID == "" || len(input.UserID) > domain.MaxIdentifierSize {
		return domain.CastVoteOutput{}, domain.ErrInvalidVoteInput
	}

	now := time.Now().UTC()
	output, err := s.redisStore.AtomicCheckAndVote(input, now)
	if err != nil {
		return domain.CastVoteOutput{}, err
	}

	time.Sleep(simulatedVoteRTT)

	// Only publish an async VoteCast event to Kafka if this was a brand-new vote (not an idempotent replay)
	if !output.IdempotentHit && s.batchWorker != nil {
		s.batchWorker.PublishVoteCast(domain.VoteEvent{
			PollID:         input.PollID,
			UserID:         input.UserID,
			OptionID:       input.OptionID,
			IdempotencyKey: input.IdempotencyKey,
			CreatedAt:      now,
		})
	}

	return output, nil
}

// GetPollResults implements the "Poll Read Svc (In-memory L1 Cache + Singleflight)" from SIS #1 (FR #3):
//   - Checks L1 cache first (100k active polls = ~100MB RAM, 1s TTL -> eventual consistency lag within 1-2s).
//   - On L1 cache miss, uses Singleflight so that even at 20,000 RPS only 1 request/sec hits Redis.
//   - Combines cached poll aggregate counts with strong-consistency user vote status (`user_voted_option_id`).
func (s *PollService) GetPollResults(ctx context.Context, pollID string, userID string) (domain.PollResultsView, error) {
	if err := ctx.Err(); err != nil {
		return domain.PollResultsView{}, err
	}

	poll, err := s.getPollWithSingleflight(pollID)
	if err != nil {
		return domain.PollResultsView{}, err
	}

	votedOptionID, hasVoted := s.redisStore.GetUserVote(pollID, userID)
	time.Sleep(simulatedReadRTT)

	if poll.IsExpired(time.Now().UTC()) {
		poll.Status = domain.PollStatusCompleted
	}

	return domain.PollResultsView{
		Poll:              poll,
		HasVoted:          hasVoted,
		UserVotedOptionID: votedOptionID,
		StatusText:        poll.Status.String(),
	}, nil
}

// ClosePoll allows the poll author to manually close an active poll (FR #4).
func (s *PollService) ClosePoll(ctx context.Context, pollID string, userID string) (domain.Poll, error) {
	if err := ctx.Err(); err != nil {
		return domain.Poll{}, err
	}

	closedPoll, err := s.redisStore.ClosePoll(pollID, userID)
	if err != nil {
		return domain.Poll{}, err
	}
	s.l1Cache.Set(closedPoll)
	return closedPoll, nil
}

// CacheMetrics returns L1 cache hit/miss and Singleflight Redis fetch counters for verification.
func (s *PollService) CacheMetrics() (l1Hits int64, l1Misses int64, redisFetches int64) {
	return s.l1Hits.Load(), s.l1Misses.Load(), s.redisFetches.Load()
}

func (s *PollService) getPollWithSingleflight(pollID string) (domain.Poll, error) {
	if cachedPoll, found := s.l1Cache.Get(pollID); found {
		s.l1Hits.Add(1)
		return cachedPoll, nil
	}

	s.l1Misses.Add(1)

	result, err, _ := s.requestGroup.Do(pollID, func() (any, error) {
		// Double-check L1 cache inside singleflight
		if cachedPoll, found := s.l1Cache.Get(pollID); found {
			return cachedPoll, nil
		}
		s.redisFetches.Add(1)
		freshPoll, fetchErr := s.redisStore.GetPollFromRedis(pollID, time.Now().UTC())
		if fetchErr != nil {
			return domain.Poll{}, fetchErr
		}
		s.l1Cache.Set(freshPoll)
		return freshPoll, nil
	})
	if err != nil {
		return domain.Poll{}, err
	}

	return result.(domain.Poll), nil
}
