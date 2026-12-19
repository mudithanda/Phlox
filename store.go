package main

import (
	"errors"
	"math"
	"strconv"
	"sync"
)

// Errors the store reports. The command layer adds the "ERR " prefix
var(
	ErrNotInteger = errors.New("value is not an integer or out of range")
	ErrOverflow   = errors.New("increment or decrement would overflow")
)

// Store is an in-memory key-value store that is safe for use by many goroutines at once (one per connected client)

// The mutex guards the map. A Go map must never be read while another
// goroutine writes it, or written by two goroutines at once.

type Store struct {
	mu sync.RWMutex
	data map[string]string
}

func NewStore() *Store {
	return &Store{
		data: make(map[string]string),
	}
}

// Set stores value under key, replacing any existing value.
func (s *Store) Set(key, value string) {
	s.mu.Lock() // exclusive: we are writing
	defer s.mu.Unlock()
	s.data[key] = value
}

// Get returns the value for key. The bool is false if the key is missing,
// which lets callers tell "missing" apart from "empty string"
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock() // shared: many readers may hold this together
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Delete removes the given keys and returns how many actually existed
func (s *Store) Delete(keys ...string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	removed := 0
	for _, k := range keys {
		if _, ok := s.data[k]; ok {
			delete(s.data, k)
			removed ++
		}
	}
	return removed
}

// Exists returns how many of the given keys exist. Like Redis, a key named twice is counted twice
func (s *Store) Exists(keys ...string) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0

	for _, k := range keys {
		if _, ok := s.data[k]; ok {
			n++
		}
	}
	return n
}

// Len returns the number of keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// Incr adds 1 to the integer stored at key (a missing key counts as 0) and returns the new value

// It is a read-modify-write, so the lock is held for the WHOLE operation.
// Locking the read and the write separately would let two clients read the
// same old value and both write old+1, losing an increment
func (s *Store) Incr(key string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var cur int64
	if v, ok := s.data[key]; ok {
		n, err := strconv.ParseInt(v, 10, 64)
		// Redis only accepts canonical integers: no "+5", "007" or "-0"
		if err != nil || strconv.FormatInt(n, 10) != v {
			return 0, ErrNotInteger
		}
		cur = n
	}
	if cur == math.MaxInt64 {
		return 0, ErrOverflow
	}
	cur ++
	s.data[key] = strconv.FormatInt(cur, 10)
	return cur, nil
}