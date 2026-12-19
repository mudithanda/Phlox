package main

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// ----------
// helpers
// ----------

func tempAOF(t *testing.T) string {
	t.Helper()
	return filepath.Join(t.TempDir(), "appendonly.aof")
}

// startAOFServer starts a server whose data lives in the file at path.
// Calling srv.Close() and starting another on the same path is a "restart".
func startAOFServer(t *testing.T, path string, policy FsyncPolicy) *Server {
	t.Helper()
	srv := NewServer("127.0.0.1:0")
	if err := srv.EnableAOF(path, policy); err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close) // Close is safe to call twice
	return srv
}

func writeAOFFile(t *testing.T, path string, records ...[]string) {
	t.Helper()
	var b strings.Builder
	for _, r := range records {
		b.WriteString(encodeCommand(r...))
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

// readLog parses the AOF file into its records
func readLog(t *testing.T, path string) [][]string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	r := bufio.NewReader(bytes.NewReader(data))
	var out [][]string
	for {
		args, err := ReadCommand(r)
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("log is not valid RESP: %v", err)
		}
		out = append(out, args)
	}
}

// runRec runs a command and returns both the reply and the AOF record
func runRec(st *Store, args ...string) (string, []string) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	rec := execute(st, w, args)
	w.Flush()
	return buf.String(), rec
}

// getValue sends GET over TCP and returns the value and whether it exists
func getValue(t *testing.T, srv *Server, key string) (string, bool) {
	t.Helper()
	conn := dial(t, srv)
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write([]byte(encodeCommand("GET", key))); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	head, err := br.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if head == "$-1\r\n" {
		return "", false
	}
	val, err := br.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSuffix(val, "\r\n"), true
}

func assertMsBetween(t *testing.T, got string, from time.Time, d time.Duration) {
	t.Helper()
	n, err := strconv.ParseInt(got, 10, 64)
	if err != nil {
		t.Fatalf("%q is not a number", got)
	}
	lo := from.Add(d).UnixMilli()
	hi := time.Now().Add(d).UnixMilli()
	if n < lo || n > hi {
		t.Fatalf("deadline %d not within [%d, %d]", n, lo, hi)
	}
}

func fileBytes(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// ----------------------------------------------
// the headline feature: data survives a restart
// ----------------------------------------------

func TestAOFSurvivesRestart(t *testing.T) {
	path := tempAOF(t)

	srv := startAOFServer(t, path, FsyncEverySec)
	conn := dial(t, srv)
	expectReply(t, conn, encodeCommand("SET", "a", "1"), "+OK\r\n")
	expectReply(t, conn, encodeCommand("SET", "b", "hello", "EX", "100"), "+OK\r\n")
	expectReply(t, conn, encodeCommand("INCR", "a"), ":2\r\n")
	expectReply(t, conn, encodeCommand("SET", "c", "x"), "+OK\r\n")
	expectReply(t, conn, encodeCommand("DEL", "c"), ":1\r\n")
	expectReply(t, conn, encodeCommand("EXPIRE", "a", "100"), ":1\r\n")
	srv.Close() // the "crash"/stop

	srv2 := startAOFServer(t, path, FsyncEverySec)
	if v, ok := getValue(t, srv2, "a"); !ok || v != "2" {
		t.Fatalf("a = %q, %v; want 2", v, ok)
	}
	if v, ok := getValue(t, srv2, "b"); !ok || v != "hello" {
		t.Fatalf("b = %q, %v; want hello", v, ok)
	}
	if _, ok := getValue(t, srv2, "c"); ok {
		t.Fatal("c was deleted before the restart but came back")
	}
	if n := srv2.store.TTL("b"); n < 98 || n > 100 {
		t.Fatalf("TTL b = %d after restart, want about 100", n)
	}
	if n := srv2.store.TTL("a"); n < 98 || n > 100 {
		t.Fatalf("TTL a = %d after restart, want about 100 (EXPIRE was logged)", n)
	}
}

func TestAOFWorksWithEveryFsyncPolicy(t *testing.T) {
	for _, p := range []FsyncPolicy{FsyncAlways, FsyncEverySec, FsyncNo} {
		t.Run(fmt.Sprint(p), func(t *testing.T) {
			path := tempAOF(t)
			srv := startAOFServer(t, path, p)
			conn := dial(t, srv)
			expectReply(t, conn, encodeCommand("SET", "k", "v"), "+OK\r\n")
			srv.Close()
			srv2 := startAOFServer(t, path, p)
			if v, ok := getValue(t, srv2, "k"); !ok || v != "v" {
				t.Fatalf("got %q, %v", v, ok)
			}
		})
	}
}

func TestParseFsyncPolicy(t *testing.T) {
	for in, want := range map[string]FsyncPolicy{
		"always": FsyncAlways, "EverySec": FsyncEverySec, "no": FsyncNo,
	} {
		if got, err := ParseFsyncPolicy(in); err != nil || got != want {
			t.Fatalf("%q: got %v, %v", in, got, err)
		}
	}
	if _, err := ParseFsyncPolicy("sometimes"); err == nil {
		t.Fatal("unknown policy accepted")
	}
}

// ------------------
// what gets logged
// ------------------

func TestAOFLogsOnlySuccessfulWrites(t *testing.T) {
	path := tempAOF(t)
	srv := startAOFServer(t, path, FsyncNo)
	conn := dial(t, srv)

	expectReply(t, conn, encodeCommand("SET", "a", "1"), "+OK\r\n") // logged
	expectReply(t, conn, encodeCommand("SET", "t", "x"), "+OK\r\n") // logged
	// none of the following may reach the log:
	expectReply(t, conn, encodeCommand("GET", "a"), "$1\r\n1\r\n")
	expectReply(t, conn, encodeCommand("PING"), "+PONG\r\n")
	expectReply(t, conn, encodeCommand("DBSIZE"), ":2\r\n")
	expectReply(t, conn, encodeCommand("EXISTS", "a"), ":1\r\n")
	expectReply(t, conn, encodeCommand("TTL", "a"), ":-1\r\n")
	expectReply(t, conn, encodeCommand("INCR", "t"), "-ERR value is not an integer or out of range\r\n")
	expectReply(t, conn, encodeCommand("SET", "bad", "v", "EX", "abc"), "-ERR value is not an integer or out of range\r\n")
	expectReply(t, conn, encodeCommand("DEL", "missing"), ":0\r\n")
	expectReply(t, conn, encodeCommand("EXPIRE", "missing", "10"), ":0\r\n")
	expectReply(t, conn, encodeCommand("NOPE"), "-ERR unknown command 'NOPE'\r\n")
	srv.Close()

	want := [][]string{{"SET", "a", "1"}, {"SET", "t", "x"}}
	if got := readLog(t, path); !reflect.DeepEqual(got, want) {
		t.Fatalf("log = %q, want %q", got, want)
	}
}

// The log must hold absolute deadlines and states, never "in 10 seconds"
func TestAOFWritesAbsoluteDeadlinesAndStates(t *testing.T) {
	path := tempAOF(t)
	srv := startAOFServer(t, path, FsyncNo)
	conn := dial(t, srv)
	start := time.Now()
	future := strconv.FormatInt(start.Add(time.Hour).UnixMilli(), 10)

	expectReply(t, conn, encodeCommand("SET", "k", "v", "EX", "100"), "+OK\r\n")
	expectReply(t, conn, encodeCommand("EXPIRE", "k", "200"), ":1\r\n")
	expectReply(t, conn, encodeCommand("SET", "n", "5", "EX", "50"), "+OK\r\n")
	expectReply(t, conn, encodeCommand("INCR", "n"), ":6\r\n")
	expectReply(t, conn, encodeCommand("SET", "m", "1"), "+OK\r\n")
	expectReply(t, conn, encodeCommand("INCR", "m"), ":2\r\n")
	expectReply(t, conn, encodeCommand("EXPIRE", "k", "0"), ":1\r\n")
	expectReply(t, conn, encodeCommand("SET", "z", "1", "PXAT", future), "+OK\r\n")
	srv.Close()

	log := readLog(t, path)
	if len(log) != 8 {
		t.Fatalf("got %d records: %q", len(log), log)
	}
	// SET k v EX 100  ->  SET k v PXAT <now+100s>
	if !reflect.DeepEqual(log[0][:4], []string{"SET", "k", "v", "PXAT"}) {
		t.Fatalf("record 0 = %q", log[0])
	}
	assertMsBetween(t, log[0][4], start, 100*time.Second)
	// EXPIRE k 200  ->  PEXPIREAT k <now+200s>
	if !reflect.DeepEqual(log[1][:2], []string{"PEXPIREAT", "k"}) {
		t.Fatalf("record 1 = %q", log[1])
	}
	assertMsBetween(t, log[1][2], start, 200*time.Second)
	// INCR keeps the TTL and is logged as the resulting state
	if !reflect.DeepEqual(log[3][:4], []string{"SET", "n", "6", "PXAT"}) || log[3][4] != log[2][4] {
		t.Fatalf("INCR record = %q, SET record = %q", log[3], log[2])
	}
	if !reflect.DeepEqual(log[5], []string{"SET", "m", "2"}) {
		t.Fatalf("INCR without TTL record = %q", log[5])
	}
	// EXPIRE with a deadline already past removes the key: logged as DEL
	if !reflect.DeepEqual(log[6], []string{"DEL", "k"}) {
		t.Fatalf("record 6 = %q", log[6])
	}
	// a client-supplied PXAT is kept as is
	if !reflect.DeepEqual(log[7], []string{"SET", "z", "1", "PXAT", future}) {
		t.Fatalf("record 7 = %q", log[7])
	}
	for _, r := range log {
		for _, word := range r {
			if strings.EqualFold(word, "EX") || strings.EqualFold(word, "EXPIRE") {
				t.Fatalf("relative time leaked into the log: %q", r)
			}
		}
	}
}

// ---------
// replay
// ---------

func TestReplayDoesNotUseTheClockToExpire(t *testing.T) {
	base := newFakeClock().Now()
	t1 := strconv.FormatInt(base.Add(10*time.Second).UnixMilli(), 10)
	t2 := strconv.FormatInt(base.Add(100*time.Second).UnixMilli(), 10)
	path := tempAOF(t)
	writeAOFFile(t, path,
		[]string{"SET", "extended", "5", "PXAT", t1}, // deadline t1 ...
		[]string{"PEXPIREAT", "extended", t2},        // ... later moved to t2
		[]string{"SET", "dead", "1", "PXAT", t1},
		[]string{"SET", "live", "1", "PXAT", t2},
		[]string{"SET", "forever", "1"},
		// two deadline moves in a row: the first one is already past at
		// replay time, the second is not. The key must still be there.
		[]string{"SET", "moved", "7"},
		[]string{"PEXPIREAT", "moved", t1},
		[]string{"PEXPIREAT", "moved", t2},
	)

	t.Run("replayed at t=50s", func(t *testing.T) {
		st, clk := newTestStore(t)
		clk.Advance(50 * time.Second)
		if n, err := ReplayAOF(path, st); err != nil || n != 8 {
			t.Fatalf("replayed %d, err %v", n, err)
		}
		// t1 is already past, but PEXPIREAT moved it: the key must survive.
		// (If expiry ran during replay, "extended" would be gone by now.)
		if v, ok := st.Get("extended"); !ok || v != "5" {
			t.Fatalf("extended = %q, %v; want alive", v, ok)
		}
		if n := st.TTL("extended"); n != 50 {
			t.Fatalf("TTL extended = %d, want 50", n)
		}
		if v, ok := st.Get("moved"); !ok || v != "7" {
			t.Fatalf("moved = %q, %v; want alive (its last deadline is t2)", v, ok)
		}
		if _, ok := st.Get("dead"); ok {
			t.Fatal("dead should have expired at t1")
		}
		if _, ok := st.Get("live"); !ok {
			t.Fatal("live should still be alive")
		}
	})

	t.Run("replayed at t=1h", func(t *testing.T) {
		st, clk := newTestStore(t)
		clk.Advance(time.Hour)
		if _, err := ReplayAOF(path, st); err != nil {
			t.Fatal(err)
		}
		for _, k := range []string{"extended", "moved", "dead", "live"} {
			if _, ok := st.Get(k); ok {
				t.Fatalf("%s should be long expired", k)
			}
		}
		if _, ok := st.Get("forever"); !ok {
			t.Fatal("a key without a deadline must survive")
		}
	})
}

func TestReplayMissingFileIsFine(t *testing.T) {
	st, _ := newTestStore(t)
	if n, err := ReplayAOF(filepath.Join(t.TempDir(), "nope.aof"), st); err != nil || n != 0 {
		t.Fatalf("n=%d err=%v", n, err)
	}
}

// A crash can cut the last command at ANY byte. Try every cut point
func TestTornTailIsTruncatedAtEveryCutPoint(t *testing.T) {
	good := encodeCommand("SET", "a", "1") + encodeCommand("SET", "b", "2")
	last := encodeCommand("SET", "c", "3")

	for cut := 1; cut < len(last); cut++ {
		path := tempAOF(t)
		os.WriteFile(path, []byte(good+last[:cut]), 0o644)
		st, _ := newTestStore(t)

		n, err := ReplayAOF(path, st)
		if err != nil || n != 2 {
			t.Fatalf("cut %d: replayed %d, err %v", cut, n, err)
		}
		if got := fileBytes(t, path); string(got) != good {
			t.Fatalf("cut %d: file not truncated to the last whole command: %q", cut, got)
		}
		if _, ok := st.Get("c"); ok {
			t.Fatalf("cut %d: half a command was applied", cut)
		}
		if v, _ := st.Get("b"); v != "2" {
			t.Fatalf("cut %d: earlier data lost", cut)
		}
	}

	// the whole last command present: nothing to truncate
	path := tempAOF(t)
	os.WriteFile(path, []byte(good+last), 0o644)
	st, _ := newTestStore(t)
	if n, err := ReplayAOF(path, st); err != nil || n != 3 {
		t.Fatalf("complete file: n=%d err=%v", n, err)
	}
}

// After truncating, new writes must continue cleanly from the good end
func TestServerContinuesAfterTornTail(t *testing.T) {
	path := tempAOF(t)
	good := encodeCommand("SET", "a", "1")
	os.WriteFile(path, []byte(good+"*3\r\n$3\r\nSET\r\n$1\r\nk"), 0o644)

	srv := startAOFServer(t, path, FsyncNo)
	conn := dial(t, srv)
	expectReply(t, conn, encodeCommand("SET", "b", "2"), "+OK\r\n")
	srv.Close()

	want := [][]string{{"SET", "a", "1"}, {"SET", "b", "2"}}
	if got := readLog(t, path); !reflect.DeepEqual(got, want) {
		t.Fatalf("log = %q, want %q", got, want)
	}
}

func TestCorruptMiddleRefusesToStart(t *testing.T) {
	path := tempAOF(t)
	content := encodeCommand("SET", "a", "1") + "this is not resp\r\n" + encodeCommand("SET", "b", "2")
	os.WriteFile(path, []byte(content), 0o644)
	st, _ := newTestStore(t)

	n, err := ReplayAOF(path, st)
	if err == nil || !strings.Contains(err.Error(), "corrupt") {
		t.Fatalf("want a corruption error, got %v", err)
	}
	if n != 1 {
		t.Fatalf("replayed %d before the corruption, want 1", n)
	}
	if got := string(fileBytes(t, path)); got != content {
		t.Fatal("a corrupt file must be left untouched")
	}

	srv := NewServer("127.0.0.1:0")
	if err := srv.EnableAOF(path, FsyncNo); err == nil {
		t.Fatal("the server started on a corrupt AOF")
	}
}

func TestCommandThatFailsOnReplayIsReported(t *testing.T) {
	path := tempAOF(t)
	writeAOFFile(t, path, []string{"SET", "a", "text"}, []string{"INCR", "a"})
	st, _ := newTestStore(t)
	_, err := ReplayAOF(path, st)
	if err == nil || !strings.Contains(err.Error(), "failed on replay") {
		t.Fatalf("got %v", err)
	}
}

// Replaying must never append: otherwise the file doubles on every restart
func TestReplayDoesNotWriteToTheLog(t *testing.T) {
	path := tempAOF(t)
	writeAOFFile(t, path, []string{"SET", "a", "1"}, []string{"SET", "b", "2"}, []string{"DEL", "a"})
	before := fileBytes(t, path)

	for i := 0; i < 3; i++ {
		srv := startAOFServer(t, path, FsyncAlways)
		srv.Close()
		if got := fileBytes(t, path); !bytes.Equal(got, before) {
			t.Fatalf("restart %d changed the file: %q", i+1, got)
		}
	}
}

// ------------------------------------------------------------------------
// concurrency: log order must equal the order the store applied commands
// ------------------------------------------------------------------------

func TestLogOrderMatchesStoreOrderUnderConcurrency(t *testing.T) {
	path := tempAOF(t)
	srv := NewServer("127.0.0.1:0")
	// Make the gap between "applied" and "logged" long and random. If apply
	// and log are not one locked step, a command applied FIRST can be logged
	// LAST, and the log then replays to a different final value.
	srv.testHook = func() { time.Sleep(time.Duration(rand.Intn(300)) * time.Microsecond) }
	if err := srv.EnableAOF(path, FsyncNo); err != nil {
		t.Fatal(err)
	}
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)

	var wg sync.WaitGroup
	// Many clients overwrite the same key...
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			conn, err := net.Dial("tcp", srv.Addr())
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			br := bufio.NewReader(conn)
			for j := 0; j < 40; j++ {
				conn.Write([]byte(encodeCommand("SET", "k", fmt.Sprintf("g%d-%d", g, j))))
				if line, err := br.ReadString('\n'); err != nil || line != "+OK\r\n" {
					t.Errorf("SET reply %q, %v", line, err)
					return
				}
				// ...and bump a shared counter (each INCR is logged as a state).
				conn.Write([]byte(encodeCommand("INCR", "n")))
				if _, err := br.ReadString('\n'); err != nil {
					t.Error(err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	liveK, _ := getValue(t, srv, "k")
	liveN, _ := getValue(t, srv, "n")
	if liveN != strconv.Itoa(8*40) {
		t.Fatalf("live counter = %s, want %d", liveN, 8*40)
	}
	srv.Close()

	// Every INCR is logged as "SET n <value>". Read in file order those
	// values must be exactly 1, 2, 3, ...: any reordering breaks the run.
	want := 0
	for _, r := range readLog(t, path) {
		if r[0] == "SET" && r[1] == "n" {
			want++
			if r[2] != strconv.Itoa(want) {
				t.Fatalf("log record %d for n holds %s: the log order differs from the order the store applied the commands", want, r[2])
			}
		}
	}
	if want != 8*40 {
		t.Fatalf("log holds %d INCR records, want %d", want, 8*40)
	}

	srv2 := startAOFServer(t, path, FsyncNo)
	if v, _ := getValue(t, srv2, "k"); v != liveK {
		t.Fatalf("after restart k = %q, but it was %q before: the log order differs from the store order", v, liveK)
	}
	if v, _ := getValue(t, srv2, "n"); v != liveN {
		t.Fatalf("after restart n = %q, but it was %q before", v, liveN)
	}
}

// ---------------------
// the AOF type itself
// ---------------------

func TestAOFCloseIsIdempotentAndRejectsAppends(t *testing.T) {
	a, err := OpenAOF(tempAOF(t), FsyncEverySec)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Append([]string{"SET", "a", "1"}); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil { // second close must not panic
		t.Fatal(err)
	}
	if err := a.Append([]string{"SET", "b", "2"}); err == nil {
		t.Fatal("Append after Close succeeded")
	}
}

// If the write cannot be logged, the client must not be told "OK".
func TestFailedLogWriteDropsTheConnectionInsteadOfReplyingOK(t *testing.T) {
	srv := startAOFServer(t, tempAOF(t), FsyncNo)
	conn := dial(t, srv)
	expectReply(t, conn, encodeCommand("SET", "a", "1"), "+OK\r\n")

	srv.aof.Close() // simulate the log becoming unwritable

	conn.Write([]byte(encodeCommand("SET", "b", "2")))
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	got := make([]byte, 16)
	if n, err := conn.Read(got); err == nil {
		t.Fatalf("got a reply %q for a write that was not logged", got[:n])
	}
}

// ----------------------------------------------------------
// the new commands, at the command level with a fake clock
// ----------------------------------------------------------

func TestPXATAndPEXPIREAT(t *testing.T) {
	st, clk := newTestStore(t)
	base := clk.Now()
	at := func(d time.Duration) string { return strconv.FormatInt(base.Add(d).UnixMilli(), 10) }

	reply, rec := runRec(st, "SET", "k", "v", "PXAT", at(10*time.Second))
	if reply != "+OK\r\n" || !reflect.DeepEqual(rec, []string{"SET", "k", "v", "PXAT", at(10 * time.Second)}) {
		t.Fatalf("reply %q, record %q", reply, rec)
	}
	if got, _ := runRec(st, "TTL", "k"); got != ":10\r\n" {
		t.Fatalf("TTL = %q", got)
	}

	// PEXPIREAT moves the deadline and is logged as itself
	reply, rec = runRec(st, "PEXPIREAT", "k", at(20*time.Second))
	if reply != ":1\r\n" || !reflect.DeepEqual(rec, []string{"PEXPIREAT", "k", at(20 * time.Second)}) {
		t.Fatalf("reply %q, record %q", reply, rec)
	}
	if got, _ := runRec(st, "TTL", "k"); got != ":20\r\n" {
		t.Fatalf("TTL = %q", got)
	}

	// missing key: :0 and nothing to log
	if reply, rec = runRec(st, "PEXPIREAT", "nope", at(time.Hour)); reply != ":0\r\n" || rec != nil {
		t.Fatalf("reply %q, record %q", reply, rec)
	}

	// a deadline already in the past removes the key and is logged as DEL
	reply, rec = runRec(st, "PEXPIREAT", "k", at(-time.Second))
	if reply != ":1\r\n" || !reflect.DeepEqual(rec, []string{"DEL", "k"}) {
		t.Fatalf("reply %q, record %q", reply, rec)
	}
	if got, _ := runRec(st, "GET", "k"); got != "$-1\r\n" {
		t.Fatalf("key survived a past deadline: %q", got)
	}

	// SET ... PXAT with a past deadline: accepted, the key is simply gone
	if reply, _ = runRec(st, "SET", "old", "v", "PXAT", at(-time.Minute)); reply != "+OK\r\n" {
		t.Fatalf("reply %q", reply)
	}
	if got, _ := runRec(st, "GET", "old"); got != "$-1\r\n" {
		t.Fatalf("expired-on-arrival key is readable: %q", got)
	}
}

func TestPXATValidation(t *testing.T) {
	st, _ := newTestStore(t)
	for _, c := range []struct {
		args []string
		want string
	}{
		{[]string{"SET", "k", "v", "PXAT", "abc"}, "-ERR value is not an integer or out of range\r\n"},
		{[]string{"SET", "k", "v", "PXAT", "0"}, "-ERR invalid expire time in 'set' command\r\n"},
		{[]string{"SET", "k", "v", "PXAT", "99999999999999999"}, "-ERR invalid expire time in 'set' command\r\n"},
		{[]string{"SET", "k", "v", "PXAT"}, "-ERR syntax error\r\n"},
		{[]string{"PEXPIREAT", "k", "abc"}, "-ERR value is not an integer or out of range\r\n"},
		{[]string{"PEXPIREAT", "k", "99999999999999999"}, "-ERR invalid expire time in 'pexpireat' command\r\n"},
		{[]string{"PEXPIREAT", "k"}, "-ERR wrong number of arguments for 'pexpireat' command\r\n"},
	} {
		reply, rec := runRec(st, c.args...)
		if reply != c.want || rec != nil {
			t.Fatalf("%q: reply %q, record %q; want %q and no record", c.args, reply, rec, c.want)
		}
	}
	if got, _ := runRec(st, "EXISTS", "k"); got != ":0\r\n" {
		t.Fatal("a rejected SET left a key behind")
	}
}
