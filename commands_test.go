package main

import (
	"bufio"
	"bytes"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// run executes one command against st and returns the raw RESP reply.
func run(st *Store, args ...string) string {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	execute(st, w, args)
	w.Flush()
	return buf.String()
}

// encodeCommand builds the RESP bytes a client would send for a command.
func encodeCommand(args ...string) string {
	var b strings.Builder
	b.WriteString("*" + strconv.Itoa(len(args)) + "\r\n")
	for _, a := range args {
		b.WriteString("$" + strconv.Itoa(len(a)) + "\r\n" + a + "\r\n")
	}
	return b.String()
}

func TestCommandReplies(t *testing.T) {
	st := NewStore()
	steps := []struct {
		args []string
		want string
	}{
		{[]string{"GET", "name"}, "$-1\r\n"},
		{[]string{"SET", "name", "mudit"}, "+OK\r\n"},
		{[]string{"GET", "name"}, "$5\r\nmudit\r\n"},
		{[]string{"SET", "name", "go"}, "+OK\r\n"}, // overwrite
		{[]string{"GET", "name"}, "$2\r\ngo\r\n"},
		{[]string{"EXISTS", "name"}, ":1\r\n"},
		{[]string{"EXISTS", "name", "name", "nope"}, ":2\r\n"},
		{[]string{"DBSIZE"}, ":1\r\n"},
		{[]string{"DEL", "name", "nope"}, ":1\r\n"},
		{[]string{"GET", "name"}, "$-1\r\n"},
		{[]string{"DBSIZE"}, ":0\r\n"},
		{[]string{"INCR", "counter"}, ":1\r\n"},
		{[]string{"INCR", "counter"}, ":2\r\n"},
		{[]string{"GET", "counter"}, "$1\r\n2\r\n"},
		{[]string{"SET", "text", "abc"}, "+OK\r\n"},
		{[]string{"INCR", "text"}, "-ERR value is not an integer or out of range\r\n"},
		{[]string{"SET", "big", "9223372036854775807"}, "+OK\r\n"},
		{[]string{"INCR", "big"}, "-ERR increment or decrement would overflow\r\n"},
		{[]string{"set", "lower", "case"}, "+OK\r\n"},
		{[]string{"SET", "k", "v", "EX", "10"}, "-ERR syntax error\r\n"},
		{[]string{"GET", "k"}, "$-1\r\n"}, // the rejected SET stored nothing
		{[]string{"get"}, "-ERR wrong number of arguments for 'get' command\r\n"},
		{[]string{"SET", "onlykey"}, "-ERR wrong number of arguments for 'set' command\r\n"},
		{[]string{"DEL"}, "-ERR wrong number of arguments for 'del' command\r\n"},
		{[]string{"EXISTS"}, "-ERR wrong number of arguments for 'exists' command\r\n"},
		{[]string{"DBSIZE", "x"}, "-ERR wrong number of arguments for 'dbsize' command\r\n"},
		{[]string{"INCR"}, "-ERR wrong number of arguments for 'incr' command\r\n"},
		{[]string{"PING", "a", "b"}, "-ERR wrong number of arguments for 'ping' command\r\n"},
		{[]string{"NOPE"}, "-ERR unknown command 'NOPE'\r\n"},
	}
	for i, s := range steps {
		if got := run(st, s.args...); got != s.want {
			t.Fatalf("step %d %q:\n got  %q\n want %q", i, s.args, got, s.want)
		}
	}
}

func TestValuesCanContainAnyBytes(t *testing.T) {
	st := NewStore()
	run(st, "SET", "k", "a\r\nb\x00c")
	if got, want := run(st, "GET", "k"), "$6\r\na\r\nb\x00c\r\n"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// OVER REAL TCP CONNECTIONS

func TestSetAndGetOverTCP(t *testing.T) {
	conn := dial(t, startTestServer(t))
	expectReply(t, conn, encodeCommand("SET", "name", "mudit"), "+OK\r\n")
	expectReply(t, conn, encodeCommand("GET", "name"), "$5\r\nmudit\r\n")
	expectReply(t, conn, encodeCommand("GET", "missing"), "$-1\r\n")
}

// Every connection talks to the same store
func TestClientsShareOneStore(t *testing.T) {
	srv := startTestServer(t)
	a, b := dial(t, srv), dial(t, srv)
	expectReply(t, a, encodeCommand("SET", "shared", "hello"), "+OK\r\n")
	expectReply(t, b, encodeCommand("GET", "shared"), "$5\r\nhello\r\n")
	expectReply(t, b, encodeCommand("DEL", "shared"), ":1\r\n")
	expectReply(t, a, encodeCommand("GET", "shared"), "$-1\r\n")
}

// Many clients incrementing the same counter at once: none may be lost.
func TestConcurrentIncrOverTCP(t *testing.T) {
	srv := startTestServer(t)
	const clients, each = 20, 25

	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := net.Dial("tcp", srv.Addr())
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			r := bufio.NewReader(conn)
			for i := 0; i < each; i++ {
				conn.SetDeadline(time.Now().Add(5 * time.Second))
				if _, err := conn.Write([]byte(encodeCommand("INCR", "hits"))); err != nil {
					t.Error(err)
					return
				}
				line, err := r.ReadString('\n')
				if err != nil || !strings.HasPrefix(line, ":") {
					t.Errorf("bad reply %q, %v", line, err)
					return
				}
			}
		}()
	}
	wg.Wait()

	conn := dial(t, srv)
	total := strconv.Itoa(clients * each)
	want := "$" + strconv.Itoa(len(total)) + "\r\n" + total + "\r\n"
	expectReply(t, conn, encodeCommand("GET", "hits"), want)
}