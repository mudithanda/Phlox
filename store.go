package main

import (
	"errors"
	"math"
	"strconv"
	"sync"
	"time"
)

// Errors the store reports. The command layer adds the "ERR " prefix
var (
	ErrNotInteger = errors.New("value is not an integer or out of range")
	ErrOverflow   = errors.New("increment or decrement would overflow")
)

// entry is one stored value plus its optional deadline
// A zero expiresAt means "never expires"
type entry struct {
	value     string
	expiresAt time.Time
}

func (e entry) expired(now time.Time) bool {
	return !e.expiresAt.IsZero() && !now.Before(e.expiresAt)
}

// Store is an in-memory key-value store that is safe for use by many goroutines at once (one per connected client)

// The mutex guards the map. A Go map must never be read while another
// goroutine writes it, or written by two goroutines at once.

// Expiry uses two strategies together:
// -> lazy: every access checks the key's deadline first (live), so a client can never observe an expired value
// -> active: a background sweeper deletes expired keys nobody reads, so they do not leak memory

type Store struct {
	mu   sync.Mutex // see the locking note on live()
	data map[string]entry
	now  func() time.Time // injectable clock so tests can skip

	// loading is true only while the AOF is being replayed. During replay
	// nothing may expire: a key whose deadline has already passed must stay
	// until replay finishes, because later log records (a PEXPIREAT that
	// extends it) may refer to it
	loading bool

	done     chan struct{} // closed to stop the sweeper
	closeOne sync.Once
	wg       sync.WaitGroup
}

func NewStore() *Store {
	return newStoreWithClock(time.Now)
}

func newStoreWithClock(now func() time.Time) *Store {
	return &Store{
		data: make(map[string]entry),
		now:  now,
		done: make(chan struct{}),
	}
}

// live returns the entry for key if it exists and has not expired
// An expired entry is deleted on the spot (lazy expiration)

// Locking: live may DELETE, which writes the map, so every caller must hold the exclusive lock
// That is why the store uses a plain Mutex
// now even Get can write.
// ---OR---
// we would use RLock, then re-check under Lock before deleting
func (s *Store) live(key string) (entry, bool) {
	e, ok := s.data[key]
	if !ok {
		return entry{}, false
	}
	if !s.loading && e.expired(s.now()) {
		delete(s.data, key)
		return entry{}, false
	}
	return e, true
}

// Now returns the store's current time (the real clock, or a fake one in tests)
func (s *Store) Now() time.Time {
	return s.now()
}

func (s *Store) setLoading(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.loading = on
}

// Set stores value under key with NO expiry like Redis, overwriting a key clears any previous TTL
func (s *Store) Set(key, value string) {
	s.mu.Lock() // exclusive: we are writing
	defer s.mu.Unlock()
	s.data[key] = entry{value: value}
}

// SetWithTTL stores value and makes it expire after ttl
func (s *Store) SetWithTTL(key, value string, ttl time.Duration) {
	s.SetAt(key, value, s.now().Add(ttl))
}

// SetAt stores value and makes it expire at the absolute time at. A deadline
// that has already passed means the key is simply gone (except during AOF
// replay, see loading)
func (s *Store) SetAt(key, value string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.loading && !at.After(s.now()) {
		delete(s.data, key)
		return
	}
	s.data[key] = entry{value: value, expiresAt: at}
}

// Get returns the value for key. The bool is false if the key is missing or expired
// which lets callers tell "missing" apart from "empty string"
func (s *Store) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.live(key)
	return e.value, ok
}

// Delete removes the given keys and returns how many actually existed
func (s *Store) Delete(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for _, k := range keys {
		if _, ok := s.live(k); ok {
			delete(s.data, k)
			removed++
		}
	}
	return removed
}

// Exists returns how many of the given keys exist. Like Redis, a key named twice is counted twice
func (s *Store) Exists(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0

	for _, k := range keys {
		if _, ok := s.live(k); ok {
			n++
		}
	}
	return n
}

// Len returns the number of keys.
// Like real Redis's DBSIZE, this can briefly include expired keys the sweeper has not removed yet
func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.data)
}

// Expire sets the key to expire after ttl. It reports whether the key existed
// A ttl <= 0 deletes the key immediately like redis
func (s *Store) Expire(key string, ttl time.Duration) bool {
	existed, _ := s.ExpireAt(key, s.now().Add(ttl))
	return existed
}

// ExpireAt sets the key to expire at the absolute time at. existed reports
// whether the key was there; deleted reports that the deadline was already
// in the past, so the key was removed instead of given a deadline
func (s *Store) ExpireAt(key string, at time.Time) (existed, deleted bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.live(key)

	if !ok {
		return false, false
	}
	if !s.loading && !at.After(s.now()) {
		delete(s.data, key)
		return true, true
	}
	e.expiresAt = at
	s.data[key] = e
	return true, false
}

// TTL returns the seconds left to live rounded to the nearest second
// -2 means the key does not exist, -1 means it exists with no expiry
func (s *Store) TTL(key string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.live(key)
	if !ok {
		return -2
	}
	if e.expiresAt.IsZero() {
		return -1
	}
	ms := e.expiresAt.Sub(s.now()).Milliseconds()
	return (ms + 500) / 1000
}

// Incr adds 1 to the integer stored at key (a missing key counts as 0) and returns the new value. An existing TTL is kept
func (s *Store) Incr(key string) (int64, error) {
	n, _, err := s.incr(key)
	return n, err
}

// incr is Incr plus the key's deadline (zero = none), which the command
// layer needs to write a self-contained AOF record

// It is a read-modify-write, so the lock is held for the WHOLE operation.
// Locking the read and the write separately would let two clients read the
// same old value and both write old+1, losing an increment
func (s *Store) incr(key string) (int64, time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var cur int64
	e, ok := s.live(key)
	if ok {
		n, err := strconv.ParseInt(e.value, 10, 64)
		// Redis only accepts canonical integers: no "+5", "007" or "-0"
		if err != nil || strconv.FormatInt(n, 10) != e.value {
			return 0, time.Time{}, ErrNotInteger
		}
		cur = n
	}
	if cur == math.MaxInt64 {
		return 0, time.Time{}, ErrOverflow
	}
	cur++
	s.data[key] = entry{value: strconv.FormatInt(cur, 10), expiresAt: e.expiresAt}
	return cur, e.expiresAt, nil
}

// sweep deletes every expired key -> active expiration. Redis samples a few random keys per cycle to bound CPU
func (s *Store) sweep() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()

	for k, e := range s.data {
		if e.expired(now) {
			delete(s.data, k)
		}
	}
}

// StartSweeper launches the background goroutine that calls sweep every interval and stop it with Close.
func (s *Store) StartSweeper(interval time.Duration) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		t := time.NewTicker(interval)
		defer t.Stop()

		for {
			select {
			case <-t.C:
				s.sweep()
			case <-s.done:
				return
			}
		}
	}()
}

// Close stops the sweeper and waits for it to exit
func (s *Store) Close() {
	s.closeOne.Do(func() { close(s.done) })
	s.wg.Wait()

}
