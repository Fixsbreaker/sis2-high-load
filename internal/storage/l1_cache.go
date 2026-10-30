package storage

import (
	"sync"
	"time"

	"polls-service/internal/domain"
)

// CachedPollEntry stores a poll snapshot in the local in-memory L1 cache with an expiration time.
type CachedPollEntry struct {
	Poll      domain.Poll
	ExpiresAt time.Time
}

// LocalPollCache implements the L1 In-Memory Cache on the Poll Read Service.
// In SIS #1 back-of-the-envelope calculations, 100,000 active polls take ~100 MB,
// which easily fits inside each application instance's RAM with a 1-second TTL.
type LocalPollCache struct {
	mu      sync.RWMutex
	entries map[string]CachedPollEntry
	ttl     time.Duration
}

// NewLocalPollCache creates an L1 cache with the configured time-to-live (e.g., 1 second).
func NewLocalPollCache(ttl time.Duration) *LocalPollCache {
	return &LocalPollCache{
		entries: make(map[string]CachedPollEntry),
		ttl:     ttl,
	}
}

// Get retrieves a poll from L1 cache if present and not expired.
func (c *LocalPollCache) Get(pollID string) (domain.Poll, bool) {
	c.mu.RLock()
	entry, found := c.entries[pollID]
	c.mu.RUnlock()

	if !found || time.Now().After(entry.ExpiresAt) {
		return domain.Poll{}, false
	}
	return clonePoll(entry.Poll), true
}

// Set stores a poll snapshot in the L1 cache for the configured TTL duration.
func (c *LocalPollCache) Set(poll domain.Poll) {
	c.mu.Lock()
	c.entries[poll.PollID] = CachedPollEntry{
		Poll:      clonePoll(poll),
		ExpiresAt: time.Now().Add(c.ttl),
	}
	c.mu.Unlock()
}

// Invalidate removes a poll from the L1 cache immediately (used on poll creation or manual close).
func (c *LocalPollCache) Invalidate(pollID string) {
	c.mu.Lock()
	delete(c.entries, pollID)
	c.mu.Unlock()
}

func clonePoll(src domain.Poll) domain.Poll {
	copiedOptions := make([]domain.PollOption, len(src.Options))
	copy(copiedOptions, src.Options)
	src.Options = copiedOptions
	return src
}
