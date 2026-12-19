package main

import (
	"errors"
	"math"
	"sort"
	"strconv"
	"sync"
	"time"
)

// Errors the store reports. The command layer adds the "ERR " prefix
var (
	ErrNotInteger = errors.New("value is not an integer or out of range")
	ErrOverflow   = errors.New("increment or decrement would overflow")

	// ErrWrongType already starts with its category, WRONGTYPE, so the
	// command layer sends it as is, without the "ERR " prefix
	ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
)

// kind says which type of value an entry holds
type kind uint8

const (
	kindString kind = iota // zero value so entry{value: v} is a string
	kindList
	kindHash
)

func (k kind) String() string {
	switch k {
	case kindList:
		return "list"
	case kindHash:
		return "hash"
	}
	return "string"
}

// entry is one stored value plus its optional deadline.
// It's a tagged union: kind says which of value, list or hash is in use. The deadline
// lives outside the value, so expiry works the same for every type.
// A zero expiresAt means "never expires"
type entry struct {
	kind      kind
	value     string            // kindString
	list      []string          // kindList
	hash      map[string]string // kindHash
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

// lookup returns the live entry for key if it holds a value of the wanted kind.
// A missing key is (zero, false, nil); a key of another kind is ErrWrongType.
// The caller must hold the lock.
func (s *Store) lookup(key string, want kind) (entry, bool, error) {
	e, ok := s.live(key)
	if !ok {
		return entry{}, false, nil
	}
	if e.kind != want {
		return entry{}, false, ErrWrongType
	}
	return e, true, nil
}

// GetString returns the string stored at key. The three outcomes are kept
// apart: missing (false, nil), a value (true, nil), or a key that holds a
// list or hash (ErrWrongType).
func (s *Store) GetString(key string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok, err := s.lookup(key, kindString)
	return e.value, ok, err
}

// Get is the simple form: the string at key, and false if the key is
// missing, expired or not a string. Use GetString when the caller must
// tell "missing" from "wrong type".
func (s *Store) Get(key string) (string, bool) {
	v, ok, err := s.GetString(key)
	return v, ok && err == nil
}

// Type returns "string", "list", "hash", or "none" for a missing key
func (s *Store) Type(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.live(key)
	if !ok {
		return "none"
	}
	return e.kind.String()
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
	e, ok, err := s.lookup(key, kindString)
	if err != nil {
		return 0, time.Time{}, err
	}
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

// Lists. Every method below copies on the way out: it never returns the
// internal slice, because the caller would read it after the lock is gone
// while another goroutine changes it.

// Push adds vals to the head (left) or tail of the list at key, creating
// the list if the key is missing, and returns the new length. Pushing to
// the head one value at a time means the LAST value ends up first
func (s *Store) Push(key string, left bool, vals ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok, err := s.lookup(key, kindList)
	if err != nil {
		return 0, err
	}

	if !ok {
		e = entry{kind: kindList}
	}

	if left {
		nl := make([]string, 0, len(vals)+len(e.list))

		for i := len(vals) - 1; i >= 0; i-- {
			nl = append(nl, vals[i])
		}
		e.list = append(nl, e.list...)
	} else {
		e.list = append(e.list, vals...)
	}
	s.data[key] = e //deadline in e is kept
	return len(e.list), nil
}

// Pop removes and returns the head (left) or tail element. A missing key
// gives ("", false, nil). A list that becomes empty is deleted. Like Redis it never
// keeps an empty list
func (s *Store) Pop(key string, left bool) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok, err := s.lookup(key, kindList)
	if err != nil || !ok {
		return "", false, err
	}

	var v string
	if left {
		v = e.list[0]
		e.list[0] = "" // let the string be garbage collected
		e.list = e.list[1:]
	} else {
		last := len(e.list) - 1
		v = e.list[last]
		e.list[last] = ""
		e.list = e.list[:last]
	}

	if len(e.list) == 0 {
		delete(s.data, key)
	} else {
		s.data[key] = e
	}
	return v, true, nil
}

// LLen returns the length of the list (0 for missing key)
func (s *Store) LLen(key string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, _, err := s.lookup(key, kindList)
	return len(e.list), err
}

// LRange returns copy of the elements from start to stop, both inclusive.
// Negative indexes count from end (-1 is the last element), out-of- range
// indexes are clamped; start after stop gives an empty result.
func (s *Store) LRange(key string, start, stop int64) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok, err := s.lookup(key, kindList)
	if err != nil || !ok {
		return []string{}, err
	}

	n := int64(len(e.list))
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n {
		return []string{}, nil
	}
	out := make([]string, stop-start+1)
	copy(out, e.list[start:stop+1])
	return out, nil
}

// ----------
// HASHES
// ----------

// HSet stores the field/values pairs (pairs = f1, v1, f2, v2, ...) in hash at key, creating if needed.
// It returns how many fields were NEW:
// Replacing the values of existing field does not count.
func (s *Store) HSet(key string, pairs []string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok, err := s.lookup(key, kindHash)
	if err != nil {
		return 0, err
	}

	if !ok {
		e = entry{kind: kindHash, hash: make(map[string]string)}
	}
	added := 0
	for i := 0; i+1 < len(pairs); i += 2 {
		if _, exists := e.hash[pairs[i]]; !exists {
			added++
		}
		e.hash[pairs[i]] = pairs[i+1]
	}
	s.data[key] = e
	return added, nil
}

// HGet returns value of one field. ok is false if key or field is missing.
func (s *Store) HGet(key, field string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok, err := s.lookup(key, kindHash)
	if err != nil || !ok {
		return "", false, err
	}
	v, found := e.hash[field]
	return v, found, nil
}

// HDel removes fields and returns how many existed.
// A hash that becomes empty gets deleted.
func (s *Store) HDel(key string, fields ...string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok, err := s.lookup(key, kindHash)
	if err != nil || !ok {
		return 0, err
	}
	removed := 0
	for _, f := range fields {
		if _, found := e.hash[f]; found {
			delete(e.hash, f)
			removed++
		}
	}
	if len(e.hash) == 0 {
		delete(s.data, key)
	}
	return removed, nil
}

// HLen returns the number of fields (0 for a missing key)
func (s *Store) HLen(key string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, _, err := s.lookup(key, kindHash)
	return len(e.hash), err
}

// HGetAll returns f1, v1, f2, v2, ... as a new slice sorted by field.
// Go randomizes map order, so without sorting the reply(and any test of it) would change from call to call.
// Redis keeps small hashes in insertion order, in this it is sorted by field.
func (s *Store) HGetAll(key string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok, err := s.lookup(key, kindHash)
	if err != nil || !ok {
		return []string{}, err
	}
	names := make([]string, 0, len(e.hash))
	for f := range e.hash {
		names = append(names, f)
	}
	sort.Strings(names)
	out := make([]string, 0, 2*len(names))
	for _, f := range names {
		out = append(out, f, e.hash[f])
	}
	return out, nil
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
