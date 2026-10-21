package main

import (
	"fmt"
	"strings"
)

// handler runs one command. args[0] is the command name itself.
type handler func(st *Store, w *Writer, args []string)

// command describes one command. arity follows the Redis convention
//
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

// SET key value
func cmdSet(st *Store, w *Writer, args []string) {
	if len(args) > 3 {
		w.Error("ERR syntax error")
		return
	}
	st.Set(args[1], args[2])
	w.SimpleString("OK")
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