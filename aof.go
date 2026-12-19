package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
	"time"
)

// FsyncPolicy says when the AOF forces its bytes onto the physical disk
type FsyncPolicy int

const (
	FsyncEverySec FsyncPolicy = iota // sync in the background once a second
	FsyncAlways                      // sync after every write: safest, slowest
	FsyncNo                          // never sync: the OS decides
)

func ParseFsyncPolicy(s string) (FsyncPolicy, error) {
	switch strings.ToLower(s) {
	case "everysec":
		return FsyncEverySec, nil
	case "always":
		return FsyncAlways, nil

	case "no":
		return FsyncNo, nil
	}
	return 0, fmt.Errorf("unknown fsync policy %q (want always, everysec or no)", s)
}

var errorAOFClosed = errors.New("aof is closed")

// AOF appends write commands to a file, in RESP, one record per command
type AOF struct {
	mu         sync.Mutex // guards f, dirty, closed
	f          *os.File
	policy     FsyncPolicy
	dirty      bool // written since the last sync (everysec only)
	closed     bool
	done       chan struct{}
	closedOnce sync.Once
	closedErr  error
	wg         sync.WaitGroup
}

// OpenAOF opens (creating if needed) the file for appending
// Call ReplayAOF first: it may truncate a torn tail
func OpenAOF(path string, policy FsyncPolicy) (*AOF, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	a := &AOF{
		f:      f,
		policy: policy,
		done:   make(chan struct{}),
	}

	if policy == FsyncEverySec {
		a.wg.Add(1)
		go a.syncLoop()
	}
	return a, nil
}

// Append writes one command record.
func (a *AOF) Append(args []string) error {
	return a.AppendMany([][]string{args})
}

// AppendMany writes several records with single write call, so they are either all in the file or
// (after a crash) cut off together at the tail.
// The whole batch goes out in one write, so crash can atmost the last record.
func (a *AOF) AppendMany(recs [][]string) error {
	var buf bytes.Buffer
	w := NewWriter(&buf)

	for _, args := range recs {
		w.ArrayHeader(len(args))
		for _, args := range args {
			w.Bulk(args) // length-prefixed, so any bytes are safe
		}
	}
	w.Flush()

	a.mu.Lock()
	defer a.mu.Unlock()

	if a.closed {
		return errorAOFClosed
	}

	if _, err := a.f.Write(buf.Bytes()); err != nil {
		return err
	}

	switch a.policy {
	case FsyncAlways:
		return a.f.Sync()
	case FsyncEverySec:
		a.dirty = true
	}
	return nil
}

// syncLoop is the everysec background goroutine
func (a *AOF) syncLoop() {
	defer a.wg.Done()
	t := time.NewTicker(time.Second)
	defer t.Stop()

	for {
		select {
		case <-t.C:
			a.mu.Lock()
			need := a.dirty && !a.closed
			a.dirty = false
			a.mu.Unlock()

			if need {
				// Outside the lock so appends are not blocked by a slow disk
				if err := a.f.Sync(); err != nil {
					log.Printf("AOF sync failed: %v", err)
				}
			}
		case <-a.done:
			return
		}
	}
}

// Close stops the background sync, flushes everything to disk and closes the file. It is safe to call more than once
func (a *AOF) Close() error {
	a.closedOnce.Do(func() {
		a.mu.Lock()
		a.closed = true
		a.mu.Unlock()
		close(a.done)
		a.wg.Wait() // the sync goroutine is gone before the file closes
		syncErr := a.f.Sync()
		closeErr := a.f.Close()
		a.closedErr = errors.Join(syncErr, closeErr)
	})
	return a.closedErr
}

// countingReader counts the bytes read from the file so replay can tell
// exactly where the last complete command ended
type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// ReplayAOF rebuilds st by running every command in the file, in order.
// It returns how many commands it replayed.

// - A missing file is fine: there is nothing to replay.
// - A command cut off at the very end (the server died mid-write) is
//   expected: the file is truncated back to the last complete command.
// - Anything else wrong (garbage in the middle, a command that fails when
//   replayed) means the file cannot be trusted: return an error and leave
//   the file untouched

func ReplayAOF(path string, st *Store) (int, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()

	// While loading, nothing expires and nothing is logged (this function only talks to the store, never to an AOF writer)
	st.setLoading(true)
	defer st.setLoading(false)

	cr := &countingReader{r: f}
	br := bufio.NewReader(cr)

	var replies bytes.Buffer
	w := NewWriter(&replies) // replies are thrown away, but we look for errors
	var good int64           // end of the last complete command
	count := 0

	for {
		args, err := ReadCommand(br)
		switch {
		case err == nil:
		case errors.Is(err, io.EOF): // clean end of file
			return count, nil
		case errors.Is(err, io.ErrUnexpectedEOF): // torn last command
			log.Printf("AOF: last command is incomplete, truncating %s to %d bytes", path, good)

			if err := f.Truncate(good); err != nil {
				return count, fmt.Errorf("truncating torn AOF tail: %w", err)
			}
			return count, f.Sync()
		default:
			return count, fmt.Errorf("AOF %s is corrupt at byte %d: %w", path, good, err)
		}

		if len(args) > 0 {
			replies.Reset()
			execute(st, w, args)
			w.Flush()

			if b := replies.Bytes(); len(b) > 0 && b[0] == '-' {
				return count, fmt.Errorf("AOF %s: command at byte %d failed on replay: %s", path, good, strings.TrimSpace(string(b)))
			}
			count++
		}
		good = cr.n - int64(br.Buffered())
	}
}
