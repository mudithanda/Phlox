package main

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// handler runs one command. args[0] is the command name itself.
type handler func(st *Store, w *Writer, args []string)

// command describes one command. arity follows the Redis convention
//	arity > 0  the command takes exactly that many words (name included)
//	arity < 0  the command takes at least -arity words

type command struct {
	arity int
	run handler
}

var commands = map[string]command {
	"PING":   {-1, cmdPing},
	"ECHO":   {2, cmdEcho},
	"SET":    {-3, cmdSet},
	"GET":    {2, cmdGet},
	"DEL":    {-2, cmdDel},
	"EXISTS": {-2, cmdExists},
	"DBSIZE": {1, cmdDBSize},
	"INCR":   {2, cmdIncr},
	"EXPIRE": {3, cmdExpire},
	"TTL":    {2, cmdTTL},
}

// execute looks the command up, checks the argument count and runs it
// args is never empty.

func execute(st *Store, w *Writer, args []string) {
	name := strings.ToUpper(args[0])
	cmd, ok := commands[name]

	if !ok {
		w.Error(fmt.Sprintf("ERR unknown command '%s'", args[0]))
		return
	}

	if (cmd.arity > 0 && len(args) != cmd.arity || cmd.arity < 0 && len(args) < -cmd.arity) {
		wrongArgs(w, strings.ToLower(name))
		return
	}
	cmd.run(st, w, args)
}

func wrongArgs(w *Writer, name string) {
	w.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", name))
}

func cmdPing(_ *Store, w *Writer, args []string) {
	switch len(args) {
	case 1:
		w.SimpleString("PONG")
	case 2:
		w.Bulk(args[1])
	default:
		wrongArgs(w, "ping")
	}
}

func cmdEcho(_ *Store, w *Writer, args []string) {
	w.Bulk(args[1])
}

// maxSeconds keeps seconds*time.Second from overflowing a time.Duration
const maxSeconds = math.MaxInt64 / int64(time.Second)

// parseSeconds parses a seconds argument, it returns a ready-to-send error message without the "ERR" prefix when the text is not usable
func parseSeconds(s, cmd string) (time.Duration, string) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, ErrNotInteger.Error()
	}
	if n > maxSeconds || n < -maxSeconds {
		return 0, fmt.Sprintf("invalid expire time in '%s' command", cmd)
	}
	return time.Duration(n) * time.Second, ""
}

// SET key value [EX seconds]
// Everything is validated BEFORE the store is touched, so a rejected SET leaves no half-applied change behind
func cmdSet(st *Store, w *Writer, args []string) {
	switch{
	case len(args) == 3:
		st.Set(args[1], args[2])
	case len(args) == 5 && strings.EqualFold(args[3], "EX"):
		ttl, msg := parseSeconds(args[4], "set")
		if msg != ""{
			w.Error("ERR " + msg)
			return
		}
		if ttl <= 0 {
			w.Error("ERR invalid expire time in 'set' command")
			return
		}
		st.SetWithTTL(args[1], args[2], ttl)
	default:
		w.Error("ERR syntax error")
		return
	}
	w.SimpleString("OK")
}

// EXPIRE key seconds -> 1 if the key exists, 0 if not
func cmdExpire(st *Store, w *Writer, args []string) {
	ttl, msg := parseSeconds(args[2], "expire")
	if msg != "" {
		w.Error("ERR " + msg)
		return
	}
	if st.Expire(args[1], ttl) {
		w.Integer(1)
	} else {
		w.Integer(0)
	}	
}

// TTL key -> seconds left, -1 means no expiry or -2 means no such key
func cmdTTL(st *Store, w *Writer, args []string) {
	w.Integer(st.TTL(args[1]))
}

func cmdGet(st *Store, w *Writer, args []string) {
	v, ok := st.Get(args[1])
	if !ok {
		w.Null()
		return 
	}
	w.Bulk(v)
}

func cmdDel(st *Store, w *Writer, args []string) {
	w.Integer(int64(st.Delete(args[1:]...)))
}

func cmdExists(st *Store, w *Writer, args []string) {
	w.Integer(int64(st.Exists(args[1:]...)))
}

func cmdDBSize(st *Store, w *Writer, _ []string) {
	w.Integer(int64(st.Len()))
}

func cmdIncr(st *Store, w *Writer, args []string) {
	n, err := st.Incr(args[1])
	if err != nil {
		w.Error("ERR " + err.Error())
		return
	}
	w.Integer(n)
}