package main

import (
	"sync"
	"testing"
	"time"
)

// fakeClock is a clock tests control by hand. It has its own mutex because the sweeper goroutine reads it while the test advances it
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func newTestStore(t *testing.T) (*Store, *fakeClock) {
	t.Helper()
	c := newFakeClock()
	st := newStoreWithClock(c.Now)
	t.Cleanup(st.Close)
	return st, c
}

func TestKeyExpiresAfterDeadline(t *testing.T) {
	st, clk := newTestStore(t)
	st.SetWithTTL("k", "v", 10*time.Second)

	clk.Advance(9 * time.Second)
	if v, ok := st.Get("k"); !ok || v != "v" {
		t.Fatalf("before deadline: got %q, %v", v, ok)
	}
	clk.Advance(1 * time.Second) // exactly at the deadline -> expired
	if _, ok := st.Get("k"); ok {
		t.Fatal("key still readable at its deadline")
	}
}

func TestExpiredKeyIsGoneForEveryCommand(t *testing.T) {
	st, clk := newTestStore(t)
	st.SetWithTTL("a", "1", time.Second)
	st.SetWithTTL("b", "5", time.Second)
	st.SetWithTTL("c", "x", time.Second)
	clk.Advance(2 * time.Second)

	if n := st.Exists("a"); n != 0 {
		t.Fatalf("Exists = %d, want 0", n)
	}
	if n := st.TTL("c"); n != -2 {
		t.Fatalf("TTL = %d, want -2", n)
	}
	if n := st.Delete("a"); n != 0 { // lazily removed by Exists above
		t.Fatalf("Delete = %d, want 0", n)
	}
	// INCR on an expired key starts from 0 and the new key has no expiry
	if n, err := st.Incr("b"); err != nil || n != 1 {
		t.Fatalf("Incr = %d, %v; want 1", n, err)
	}
	if n := st.TTL("b"); n != -1 {
		t.Fatalf("TTL after Incr on expired key = %d, want -1", n)
	}
}

func TestTTLValuesAndRounding(t *testing.T) {
	st, clk := newTestStore(t)
	if n := st.TTL("nope"); n != -2 {
		t.Fatalf("missing key: %d, want -2", n)
	}
	st.Set("plain", "v")
	if n := st.TTL("plain"); n != -1 {
		t.Fatalf("no expiry: %d, want -1", n)
	}
	st.SetWithTTL("k", "v", 10*time.Second)
	if n := st.TTL("k"); n != 10 {
		t.Fatalf("got %d, want 10", n)
	}
	clk.Advance(400 * time.Millisecond) // 9.6s left rounds to 10
	if n := st.TTL("k"); n != 10 {
		t.Fatalf("9.6s left: got %d, want 10", n)
	}
	clk.Advance(200 * time.Millisecond) // 9.4s left rounds to 9
	if n := st.TTL("k"); n != 9 {
		t.Fatalf("9.4s left: got %d, want 9", n)
	}
}

func TestPlainSetClearsTTL(t *testing.T) {
	st, clk := newTestStore(t)
	st.SetWithTTL("k", "old", 5*time.Second)
	st.Set("k", "new")
	clk.Advance(time.Hour)
	if v, ok := st.Get("k"); !ok || v != "new" {
		t.Fatalf("got %q, %v; the old TTL must be gone", v, ok)
	}
	if n := st.TTL("k"); n != -1 {
		t.Fatalf("TTL = %d, want -1", n)
	}
}

func TestExpire(t *testing.T) {
	st, clk := newTestStore(t)
	if st.Expire("nope", time.Second) {
		t.Fatal("Expire on a missing key must report false")
	}
	st.Set("k", "v")
	if !st.Expire("k", 5*time.Second) {
		t.Fatal("Expire on an existing key must report true")
	}
	if n := st.TTL("k"); n != 5 {
		t.Fatalf("TTL = %d, want 5", n)
	}
	clk.Advance(5 * time.Second)
	if _, ok := st.Get("k"); ok {
		t.Fatal("key should have expired")
	}
	// A non-positive TTL deletes the key at once
	st.Set("z", "v")
	if !st.Expire("z", 0) {
		t.Fatal("Expire(0) on an existing key must report true")
	}
	if _, ok := st.Get("z"); ok {
		t.Fatal("Expire(0) should delete the key")
	}
}

func TestIncrKeepsTTL(t *testing.T) {
	st, _ := newTestStore(t)
	st.SetWithTTL("n", "1", 30*time.Second)
	st.Incr("n")
	if n := st.TTL("n"); n != 30 {
		t.Fatalf("TTL after INCR = %d, want 30", n)
	}
}

// Active expiration -> a key nobody reads is still removed
func TestSweeperRemovesUnreadKeys(t *testing.T) {
	st, clk := newTestStore(t)
	st.SetWithTTL("a", "1", time.Second)
	st.Set("keep", "forever")
	clk.Advance(2 * time.Second)

	st.sweep() // run one cycle by hand
	if st.Len() != 1 {
		t.Fatalf("Len = %d, want 1 (only the key without expiry)", st.Len())
	}
}

func TestBackgroundSweeperRuns(t *testing.T) {
	st, clk := newTestStore(t)
	st.SetWithTTL("a", "1", time.Second)
	clk.Advance(2 * time.Second)
	st.StartSweeper(5 * time.Millisecond)

	deadline := time.Now().Add(2 * time.Second)
	for st.Len() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("background sweeper never removed the expired key")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestCloseStopsSweeperAndIsIdempotent(t *testing.T) {
	st := NewStore()
	st.StartSweeper(time.Millisecond)
	st.Close()
	st.Close() // must not panic (double close of a channel would panic)
}

// clients, expiry and the sweeper all touch the map at once
func TestConcurrentUseWithSweeper(t *testing.T) {
	st := NewStore()
	st.StartSweeper(time.Millisecond)
	t.Cleanup(st.Close)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				st.SetWithTTL("k", "v", time.Millisecond)
				st.Get("k")
				st.TTL("k")
				st.Expire("k", time.Millisecond)
				st.Incr("n")
				st.Exists("k", "n")
				st.Delete("k")
			}
		}()
	}
	wg.Wait()
}

func TestExpiryCommands(t *testing.T) {
	st, clk := newTestStore(t)
	steps := []struct {
		args []string
		want string
	}{
		{[]string{"SET", "k", "v", "EX", "10"}, "+OK\r\n"},
		{[]string{"TTL", "k"}, ":10\r\n"},
		{[]string{"set", "k2", "v", "ex", "5"}, "+OK\r\n"}, // case-insensitive
		{[]string{"TTL", "nope"}, ":-2\r\n"},
		{[]string{"SET", "plain", "v"}, "+OK\r\n"},
		{[]string{"TTL", "plain"}, ":-1\r\n"},
		{[]string{"EXPIRE", "plain", "20"}, ":1\r\n"},
		{[]string{"TTL", "plain"}, ":20\r\n"},
		{[]string{"EXPIRE", "nope", "20"}, ":0\r\n"},
		// Validation happens before storing, none of these leave a key
		{[]string{"SET", "bad", "v", "EX", "abc"}, "-ERR value is not an integer or out of range\r\n"},
		{[]string{"SET", "bad", "v", "EX", "0"}, "-ERR invalid expire time in 'set' command\r\n"},
		{[]string{"SET", "bad", "v", "EX", "-5"}, "-ERR invalid expire time in 'set' command\r\n"},
		{[]string{"SET", "bad", "v", "EX", "99999999999999999"}, "-ERR invalid expire time in 'set' command\r\n"},
		{[]string{"SET", "bad", "v", "EX"}, "-ERR syntax error\r\n"},
		{[]string{"SET", "bad", "v", "FOO", "5"}, "-ERR syntax error\r\n"},
		{[]string{"EXISTS", "bad"}, ":0\r\n"},
		{[]string{"EXPIRE", "plain", "abc"}, "-ERR value is not an integer or out of range\r\n"},
		{[]string{"EXPIRE", "plain"}, "-ERR wrong number of arguments for 'expire' command\r\n"},
		{[]string{"TTL"}, "-ERR wrong number of arguments for 'ttl' command\r\n"},
	}
	for i, s := range steps {
		if got := run(st, s.args...); got != s.want {
			t.Fatalf("step %d %q:\n got  %q\n want %q", i+1, s.args, got, s.want)
		}
	}

	clk.Advance(6 * time.Second) // k2 (5s) is gone, k (10s) is not
	if got := run(st, "GET", "k2"); got != "$-1\r\n" {
		t.Fatalf("k2 after 6s: %q", got)
	}
	if got := run(st, "GET", "k"); got != "$1\r\nv\r\n" {
		t.Fatalf("k after 6s: %q", got)
	}
	clk.Advance(5 * time.Second)
	if got := run(st, "GET", "k"); got != "$-1\r\n" {
		t.Fatalf("k after 11s: %q", got)
	}
}

// End to end over TCP with the real clock, EX 1 really expires
func TestExpiryOverTCP(t *testing.T) {
	srv := startTestServer(t)
	conn := dial(t, srv)
	expectReply(t, conn, encodeCommand("SET", "k", "v", "EX", "1"), "+OK\r\n")
	time.Sleep(1100 * time.Millisecond)
	expectReply(t, conn, encodeCommand("GET", "k"), "$-1\r\n")
}
