package main

import (
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"
)

const wrongType = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"

func TestListAndHashReplies(t *testing.T) {
	st := NewStore()
	steps := []struct {
		args []string
		want string
	}{
		{[]string{"TYPE", "l"}, "+none\r\n"},
		{[]string{"LPUSH", "l", "a", "b", "c"}, ":3\r\n"}, // pushed one by one: c b a
		{[]string{"LRANGE", "l", "0", "-1"}, "*3\r\n$1\r\nc\r\n$1\r\nb\r\n$1\r\na\r\n"},
		{[]string{"RPUSH", "l", "x"}, ":4\r\n"},
		{[]string{"LLEN", "l"}, ":4\r\n"},
		{[]string{"TYPE", "l"}, "+list\r\n"},
		{[]string{"LPOP", "l"}, "$1\r\nc\r\n"},
		{[]string{"RPOP", "l"}, "$1\r\nx\r\n"},
		{[]string{"LPOP", "nope"}, "$-1\r\n"},
		{[]string{"LLEN", "nope"}, ":0\r\n"},
		{[]string{"LRANGE", "nope", "0", "-1"}, "*0\r\n"},
		{[]string{"LRANGE", "l", "a", "1"}, "-ERR value is not an integer or out of range\r\n"},

		{[]string{"HSET", "h", "f1", "v1", "f2", "v2"}, ":2\r\n"},
		{[]string{"HSET", "h", "f1", "new", "f3", "v3"}, ":1\r\n"}, // f1 replaced, not counted
		{[]string{"HGET", "h", "f1"}, "$3\r\nnew\r\n"},
		{[]string{"HGET", "h", "zzz"}, "$-1\r\n"},
		{[]string{"HGET", "nope", "f"}, "$-1\r\n"},
		{[]string{"HLEN", "h"}, ":3\r\n"},
		{[]string{"HGETALL", "h"}, "*6\r\n$2\r\nf1\r\n$3\r\nnew\r\n$2\r\nf2\r\n$2\r\nv2\r\n$2\r\nf3\r\n$2\r\nv3\r\n"},
		{[]string{"HDEL", "h", "f1", "f1", "nope"}, ":1\r\n"},
		{[]string{"HGETALL", "nope"}, "*0\r\n"},
		{[]string{"HLEN", "nope"}, ":0\r\n"},
		{[]string{"TYPE", "h"}, "+hash\r\n"},
		{[]string{"HSET", "h", "odd"}, "-ERR wrong number of arguments for 'hset' command\r\n"},
		{[]string{"HSET", "h", "f", "v", "orphan"}, "-ERR wrong number of arguments for 'hset' command\r\n"},
		{[]string{"LPUSH", "l"}, "-ERR wrong number of arguments for 'lpush' command\r\n"},
	}
	for i, s := range steps {
		if got := run(st, s.args...); got != s.want {
			t.Errorf("step %d %v:\n got %q\nwant %q", i, s.args, got, s.want)
		}
	}
}

func TestWrongTypeMatrix(t *testing.T) {
	st := NewStore()
	run(st, "SET", "s", "1")
	run(st, "RPUSH", "l", "a", "b", "c", "d", "e", "f")
	run(st, "HSET", "h", "f", "v")

	// command -> the kind it accepts
	ops := []struct {
		args []string
		kind string
	}{
		{[]string{"GET", "KEY"}, "string"},
		{[]string{"INCR", "KEY"}, "string"},
		{[]string{"LPUSH", "KEY", "x"}, "list"},
		{[]string{"RPUSH", "KEY", "x"}, "list"},
		{[]string{"LPOP", "KEY"}, "list"},
		{[]string{"RPOP", "KEY"}, "list"},
		{[]string{"LLEN", "KEY"}, "list"},
		{[]string{"LRANGE", "KEY", "0", "-1"}, "list"},
		{[]string{"HSET", "KEY", "f", "v"}, "hash"},
		{[]string{"HGET", "KEY", "f"}, "hash"},
		{[]string{"HDEL", "KEY", "nofield"}, "hash"},
		{[]string{"HGETALL", "KEY"}, "hash"},
		{[]string{"HLEN", "KEY"}, "hash"},
	}
	keys := map[string]string{"string": "s", "list": "l", "hash": "h"}
	for _, op := range ops {
		for kind, key := range keys {
			args := append([]string(nil), op.args...)
			args[1] = key
			got := run(st, args...)
			isWrong := got == wrongType
			if kind == op.kind && isWrong {
				t.Errorf("%v on a %s must work, got WRONGTYPE", op.args[0], kind)
			}
			if kind != op.kind && !isWrong {
				t.Errorf("%v on a %s: got %q, want WRONGTYPE", op.args[0], kind, got)
			}
		}
	}
	// A wrong type attempt changes nothing
	before := run(st, "HGETALL", "h")
	run(st, "LPUSH", "h", "x")
	run(st, "HSET", "l", "f", "v")
	if run(st, "HGETALL", "h") != before || run(st, "TYPE", "l") != "+list\r\n" {
		t.Error("a WRONGTYPE command changed the data")
	}

	// Commands that work on any type
	for _, k := range []string{"s", "l", "h"} {
		if run(st, "EXISTS", k) != ":1\r\n" {
			t.Errorf("EXISTS %s", k)
		}
		if run(st, "EXPIRE", k, "100") != ":1\r\n" {
			t.Errorf("EXPIRE %s", k)
		}
		if got := run(st, "TTL", k); got != ":100\r\n" {
			t.Errorf("TTL %s = %q", k, got)
		}
	}
	// SET overwrites any type and clears the TTL.
	for _, k := range []string{"l", "h"} {
		run(st, "SET", k, "now-a-string")
		if got := run(st, "TYPE", k); got != "+string\r\n" {
			t.Errorf("TYPE after SET over %s = %q", k, got)
		}
		if got := run(st, "TTL", k); got != ":-1\r\n" {
			t.Errorf("TTL after SET over %s = %q, want -1", k, got)
		}
	}
	// DEL works on any type
	run(st, "RPUSH", "l2", "a")
	run(st, "HSET", "h2", "f", "v")
	if got := run(st, "DEL", "l2", "h2"); got != ":2\r\n" {
		t.Errorf("DEL = %q", got)
	}
}

func TestEmptyAggregatesDisappear(t *testing.T) {
	clk := newFakeClock()
	st := newStoreWithClock(clk.Now)

	run(st, "RPUSH", "l", "a", "b")
	run(st, "EXPIRE", "l", "100")
	run(st, "LPOP", "l")
	if got := run(st, "TTL", "l"); got != ":100\r\n" {
		t.Errorf("TTL must survive while the list lives, got %q", got)
	}
	run(st, "RPOP", "l") // last element
	for cmd, want := range map[string]string{"EXISTS": ":0\r\n", "TYPE": "+none\r\n", "TTL": ":-2\r\n"} {
		if got := run(st, cmd, "l"); got != want {
			t.Errorf("%s after popping last = %q, want %q", cmd, got, want)
		}
	}
	// A new list under the same name starts with NO ttl.
	run(st, "RPUSH", "l", "z")
	if got := run(st, "TTL", "l"); got != ":-1\r\n" {
		t.Errorf("recreated list inherited a TTL: %q", got)
	}

	run(st, "HSET", "h", "a", "1", "b", "2")
	run(st, "EXPIRE", "h", "100")
	run(st, "HDEL", "h", "a")
	if got := run(st, "TTL", "h"); got != ":100\r\n" {
		t.Errorf("hash TTL = %q", got)
	}
	run(st, "HDEL", "h", "b")
	if got := run(st, "EXISTS", "h"); got != ":0\r\n" {
		t.Errorf("empty hash must be gone, EXISTS = %q", got)
	}
	if st.Len() != 1 { // only "l"
		t.Errorf("Len = %d, want 1", st.Len())
	}
}

func TestListTTLAndLazyExpiry(t *testing.T) {
	clk := newFakeClock()
	st := newStoreWithClock(clk.Now)
	run(st, "RPUSH", "l", "a")
	run(st, "HSET", "h", "f", "v")
	run(st, "EXPIRE", "l", "10")
	run(st, "EXPIRE", "h", "10")
	clk.Advance(11 * time.Second)
	// TYPE first: it must not report a dead key (no other command has
	// touched, and so lazily deleted, the key yet).
	if got := run(st, "TYPE", "l"); got != "+none\r\n" {
		t.Errorf("TYPE of an expired list = %q, want +none", got)
	}
	for _, args := range [][]string{{"LLEN", "l"}, {"HLEN", "h"}} {
		if got := run(st, args...); got != ":0\r\n" {
			t.Errorf("%v on expired key = %q", args, got)
		}
	}
	// An expired list does not make a string command say WRONGTYPE.
	if got := run(st, "GET", "l"); got != "$-1\r\n" {
		t.Errorf("GET on an expired list = %q, want nil", got)
	}
}

func TestLRangeIndexes(t *testing.T) {
	st := NewStore()
	run(st, "RPUSH", "l", "a", "b", "c", "d", "e")
	cases := []struct {
		start, stop string
		want        []string
	}{
		{"0", "-1", []string{"a", "b", "c", "d", "e"}},
		{"0", "0", []string{"a"}},
		{"-1", "-1", []string{"e"}},
		{"-2", "-1", []string{"d", "e"}},
		{"1", "3", []string{"b", "c", "d"}},
		{"-100", "100", []string{"a", "b", "c", "d", "e"}}, // clamped
		{"3", "1", nil},
		{"5", "10", nil},
		{"-100", "-50", nil},
		{"2", "2", []string{"c"}},
	}
	for _, c := range cases {
		got, err := st.LRange("l", mustInt(c.start), mustInt(c.stop))
		if err != nil {
			t.Fatal(err)
		}
		if len(got) == 0 && len(c.want) == 0 {
			continue
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("LRANGE %s %s = %v, want %v", c.start, c.stop, got, c.want)
		}
	}
}

func mustInt(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

func TestStoreNeverLeaksInternalState(t *testing.T) {
	st := NewStore()
	st.Push("l", false, "a", "b", "c")
	got, _ := st.LRange("l", 0, -1)
	got[0] = "HACKED"
	again, _ := st.LRange("l", 0, -1)
	if again[0] != "a" {
		t.Fatalf("LRange returned the internal slice: %v", again)
	}

	st.HSet("h", []string{"f", "v"})
	all, _ := st.HGetAll("h")
	all[1] = "HACKED"
	if v, _, _ := st.HGet("h", "f"); v != "v" {
		t.Fatalf("HGetAll leaked internal state: %q", v)
	}

	// HSET/Push must not keep the caller's slice either.
	vals := []string{"x", "y"}
	st.Push("m", false, vals...)
	vals[0] = "HACKED"
	if r, _ := st.LRange("m", 0, 0); r[0] != "x" {
		t.Fatalf("Push kept the caller's slice: %v", r)
	}
}

// Run with -race: readers copy while writers push.
func TestConcurrentListReadersAndWriters(t *testing.T) {
	st := NewStore()
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				st.Push("l", i%2 == 0, "v")
				if i%7 == 0 {
					st.Pop("l", true)
				}
			}
		}()
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				items, _ := st.LRange("l", 0, -1)
				for range items { // read after the lock is gone
				}
				st.LLen("l")
			}
		}()
	}
	wg.Wait()
}

func TestHGetAllIsDeterministic(t *testing.T) {
	st := NewStore()
	for _, f := range []string{"z", "a", "m", "b", "y", "c"} {
		st.HSet("h", []string{f, "1"})
	}
	first, _ := st.HGetAll("h")
	for i := 0; i < 50; i++ {
		again, _ := st.HGetAll("h")
		if !reflect.DeepEqual(first, again) {
			t.Fatalf("HGETALL order changed: %v vs %v", first, again)
		}
	}
	if first[0] != "a" || first[10] != "z" {
		t.Fatalf("not sorted by field: %v", first)
	}
}

// AOF

func TestLogGetsDelBeforeCreatingCommand(t *testing.T) {
	path := tempAOF(t)
	srv := startAOFServer(t, path, FsyncAlways)
	conn := dial(t, srv)
	expectReply(t, conn, encodeCommand("RPUSH", "l", "a"), ":1\r\n")
	expectReply(t, conn, encodeCommand("RPUSH", "l", "b"), ":2\r\n") // exists: no DEL
	expectReply(t, conn, encodeCommand("HSET", "h", "f", "v"), ":1\r\n")
	expectReply(t, conn, encodeCommand("LPOP", "nope"), "$-1\r\n") // no change: no record
	expectReply(t, conn, encodeCommand("LPOP", "l"), "$1\r\na\r\n")
	expectReply(t, conn, encodeCommand("LRANGE", "l", "0", "-1"), "*1\r\n$1\r\nb\r\n") // read: no record
	expectReply(t, conn, encodeCommand("HDEL", "h", "nope"), ":0\r\n")                 // nothing removed: no record

	want := [][]string{
		{"DEL", "l"}, {"RPUSH", "l", "a"},
		{"RPUSH", "l", "b"},
		{"DEL", "h"}, {"HSET", "h", "f", "v"},
		{"LPOP", "l"},
	}
	if got := readLog(t, path); !reflect.DeepEqual(got, want) {
		t.Fatalf("log:\n got %v\nwant %v", got, want)
	}
}

func TestListsAndHashesSurviveRestart(t *testing.T) {
	path := tempAOF(t)
	srv := startAOFServer(t, path, FsyncAlways)
	conn := dial(t, srv)
	expectReply(t, conn, encodeCommand("RPUSH", "l", "a", "b", "c"), ":3\r\n")
	expectReply(t, conn, encodeCommand("LPUSH", "l", "z"), ":4\r\n")
	expectReply(t, conn, encodeCommand("RPOP", "l"), "$1\r\nc\r\n")
	expectReply(t, conn, encodeCommand("HSET", "h", "f1", "v1", "f2", "v2"), ":2\r\n")
	expectReply(t, conn, encodeCommand("HDEL", "h", "f1"), ":1\r\n")
	expectReply(t, conn, encodeCommand("RPUSH", "gone", "x"), ":1\r\n")
	expectReply(t, conn, encodeCommand("LPOP", "gone"), "$1\r\nx\r\n")
	expectReply(t, conn, encodeCommand("EXPIRE", "l", "1000"), ":1\r\n")
	conn.Close()
	srv.Close()

	srv2 := startAOFServer(t, path, FsyncAlways)
	conn2 := dial(t, srv2)
	expectReply(t, conn2, encodeCommand("LRANGE", "l", "0", "-1"), "*3\r\n$1\r\nz\r\n$1\r\na\r\n$1\r\nb\r\n")
	expectReply(t, conn2, encodeCommand("HGETALL", "h"), "*2\r\n$2\r\nf2\r\n$2\r\nv2\r\n")
	expectReply(t, conn2, encodeCommand("EXISTS", "gone"), ":0\r\n")
	expectReply(t, conn2, encodeCommand("TYPE", "l"), "+list\r\n")
}

// The trap: replay keeps expired keys. Without "DEL key" before a creating
// command, replaying "RPUSH l new" would append to the dead leftover.
func TestReplayOfRecreatedExpiredKeyStartsFromEmpty(t *testing.T) {
	clk := newFakeClock()
	base := clk.Now()
	t1 := strconv.FormatInt(base.Add(10*time.Second).UnixMilli(), 10)
	path := tempAOF(t)

	t.Run("with the DEL the server writes", func(t *testing.T) {
		writeAOFFile(t, path,
			[]string{"DEL", "l"}, []string{"RPUSH", "l", "old"},
			[]string{"PEXPIREAT", "l", t1},
			// 20 s later the key had expired; the client recreated it:
			[]string{"DEL", "l"}, []string{"RPUSH", "l", "new"},
		)
		st := newStoreWithClock(clk.Now)
		clk.Advance(time.Hour)
		if _, err := ReplayAOF(path, st); err != nil {
			t.Fatal(err)
		}
		got, _ := st.LRange("l", 0, -1)
		if !reflect.DeepEqual(got, []string{"new"}) {
			t.Fatalf("got %v, want [new] only", got)
		}
		if run(st, "TTL", "l") != ":-1\r\n" {
			t.Fatal("recreated list must not inherit the old deadline")
		}
	})

	t.Run("without the DEL it would be wrong (documents the bug)", func(t *testing.T) {
		writeAOFFile(t, path,
			[]string{"RPUSH", "l", "old"},
			[]string{"PEXPIREAT", "l", t1},
			[]string{"RPUSH", "l", "new"},
		)
		st := newStoreWithClock(clk.Now)
		clk.Advance(time.Hour)
		ReplayAOF(path, st)
		got, _ := st.LRange("l", 0, -1)
		if reflect.DeepEqual(got, []string{"new"}) {
			t.Fatal("this scenario should show the stale leftover; the DEL record is what prevents it")
		}
	})
}

// End to end: really recreate an expired key through the server, restart.
func TestRecreatedExpiredListThroughServer(t *testing.T) {
	path := tempAOF(t)
	srv := NewServer("127.0.0.1:0")
	clk := newFakeClock()
	srv.store = newStoreWithClock(clk.Now)
	if err := srv.EnableAOF(path, FsyncAlways); err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	conn := dial(t, srv)
	expectReply(t, conn, encodeCommand("RPUSH", "l", "old"), ":1\r\n")
	expectReply(t, conn, encodeCommand("EXPIRE", "l", "10"), ":1\r\n")
	clk.Advance(30 * time.Second)
	expectReply(t, conn, encodeCommand("RPUSH", "l", "new"), ":1\r\n") // old one expired: length 1
	conn.Close()
	srv.Close()

	st := NewStore()
	if _, err := ReplayAOF(path, st); err != nil {
		t.Fatal(err)
	}
	got, _ := st.LRange("l", 0, -1)
	if !reflect.DeepEqual(got, []string{"new"}) {
		t.Fatalf("after restart got %v, want [new]", got)
	}
}
