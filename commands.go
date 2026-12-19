package main

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// handler runs one command. args[0] is the command name itself.

// It returns the record to append to the AOF, or nil when nothing should be
// logged (reads, and writes that failed or changed nothing). The record is
// not always the client's command: relative times (EX, EXPIRE) are rewritten
// to absolute ones (PXAT, PEXPIREAT) so the log replays the same at any time.
type handler func(st *Store, w *Writer, args []string) []string

// command describes one command. arity follows the Redis convention
//	arity > 0  the command takes exactly that many words (name included)
//	arity < 0  the command takes at least -arity words

type command struct {
	arity int
	run   handler
}

var commands = map[string]command{
	"PING":      {-1, cmdPing},
	"ECHO":      {2, cmdEcho},
	"SET":       {-3, cmdSet},
	"GET":       {2, cmdGet},
	"DEL":       {-2, cmdDel},
	"EXISTS":    {-2, cmdExists},
	"DBSIZE":    {1, cmdDBSize},
	"INCR":      {2, cmdIncr},
	"EXPIRE":    {3, cmdExpire},
	"PEXPIREAT": {3, cmdPExpireAt},
	"TTL":       {2, cmdTTL},
	"TYPE":      {2, cmdType},
	"LPUSH":     {-3, cmdLPush},
	"RPUSH":     {-3, cmdRPush},
	"LPOP":      {2, cmdLPop},
	"RPOP":      {2, cmdRPop},
	"LLEN":      {2, cmdLLen},
	"LRANGE":    {4, cmdLRange},
	"HSET":      {-4, cmdHSet},
	"HGET":      {3, cmdHGet},
	"HDEL":      {-3, cmdHDel},
	"HGETALL":   {2, cmdHGetAll},
	"HLEN":      {2, cmdHLen},
}

// creatingCommands can create a key that don't exist yet.
// The server logs DEL Key before them in that case
var creatingCommands = map[string]bool{"LPUSH": true, "RPUSH": true, "HSET": true}

// createsKey returns a key creatingCommand would create or ""
func createsKey(args []string) string {
	if len(args) >= 2 && creatingCommands[strings.ToUpper(args[0])] {
		return args[1]
	}
	return ""
}

// replyErr sends a store error.
// ErrWrongType carries its own category (WRONGTYPE), every other error gets generic ERR prefix
func replyErr(w *Writer, err error) {
	if errors.Is(err, ErrWrongType) {
		w.Error(err.Error())
		return
	}
	w.Error("ERR " + err.Error())
}

// execute looks the command up, checks the argument count and runs it
// args is never empty. It returns the AOF record (see handler), or nil

func execute(st *Store, w *Writer, args []string) []string {
	name := strings.ToUpper(args[0])
	cmd, ok := commands[name]

	if !ok {
		w.Error(fmt.Sprintf("ERR unknown command '%s'", args[0]))
		return nil
	}

	if cmd.arity > 0 && len(args) != cmd.arity || cmd.arity < 0 && len(args) < -cmd.arity {
		wrongArgs(w, strings.ToLower(name))
		return nil
	}
	return cmd.run(st, w, args)
}

func wrongArgs(w *Writer, name string) {
	w.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", name))
}

func cmdPing(_ *Store, w *Writer, args []string) []string {
	switch len(args) {
	case 1:
		w.SimpleString("PONG")
	case 2:
		w.Bulk(args[1])
	default:
		wrongArgs(w, "ping")
	}
	return nil
}

func cmdEcho(_ *Store, w *Writer, args []string) []string {
	w.Bulk(args[1])
	return nil
}

const (
	// maxSeconds keeps seconds*time.Second from overflowing a time.Duration
	maxSeconds = math.MaxInt64 / int64(time.Second)
	// maxUnixMs is the last millisecond of the year 9999: a sane upper bound for an absolute deadline
	maxUnixMs = 253402300799000
)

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

// parseUnixMs parses an absolute deadline in Unix milliseconds
func parseUnixMs(s, cmd string) (time.Time, string) {
	ms, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return time.Time{}, ErrNotInteger.Error()
	}
	if ms > maxUnixMs || ms < -maxUnixMs {
		return time.Time{}, fmt.Sprintf("invalid expire time in '%s' command", cmd)
	}
	return time.UnixMilli(ms), ""
}

// atMs drops the sub-millisecond part so the deadline the store keeps is exactly the deadline written to the log
func atMs(t time.Time) time.Time { return time.UnixMilli(t.UnixMilli()) }

func ms(t time.Time) string { return strconv.FormatInt(t.UnixMilli(), 10) }

// SET key value [EX seconds]
// Everything is validated BEFORE the store is touched, so a rejected SET leaves no half-applied change behind
func cmdSet(st *Store, w *Writer, args []string) []string {
	switch {
	case len(args) == 3:
		st.Set(args[1], args[2])
		w.SimpleString("OK")
		return args

	case len(args) == 5 && strings.EqualFold(args[3], "EX"):
		ttl, msg := parseSeconds(args[4], "set")
		if msg != "" {
			w.Error("ERR " + msg)
			return nil
		}
		if ttl <= 0 {
			w.Error("ERR invalid expire time in 'set' command")
			return nil
		}
		return setAt(st, w, args[1], args[2], st.Now().Add(ttl))

	case len(args) == 5 && strings.EqualFold(args[3], "PXAT"):
		at, msg := parseUnixMs(args[4], "set")
		if msg != "" {
			w.Error("ERR " + msg)
			return nil
		}
		if at.UnixMilli() <= 0 {
			w.Error("ERR invalid expire time in 'set' command")
			return nil
		}
		return setAt(st, w, args[1], args[2], at)

	default:
		w.Error("ERR syntax error")
		return nil
	}
}

// setAt stores key with an absolute deadline and returns the AOF record
// always the PXAT form, whatever form the client used
func setAt(st *Store, w *Writer, key, value string, at time.Time) []string {
	at = atMs(at)
	st.SetAt(key, value, at)
	w.SimpleString("OK")
	return []string{"SET", key, value, "PXAT", ms(at)}
}

// EXPIRE key seconds -> :1 if the key exists, :0 if not
func cmdExpire(st *Store, w *Writer, args []string) []string {
	ttl, msg := parseSeconds(args[2], "expire")
	if msg != "" {
		w.Error("ERR " + msg)
		return nil
	}
	return expireAt(st, w, args[1], atMs(st.Now().Add(ttl)))
}

// PEXPIREAT key unix-ms -> :1 if the key exists, :0 if not
func cmdPExpireAt(st *Store, w *Writer, args []string) []string {
	at, msg := parseUnixMs(args[2], "pexpireat")
	if msg != "" {
		w.Error("ERR " + msg)
		return nil
	}
	return expireAt(st, w, args[1], at)
}

func expireAt(st *Store, w *Writer, key string, at time.Time) []string {
	existed, deleted := st.ExpireAt(key, at)
	if !existed {
		w.Integer(0)
		return nil
	}
	w.Integer(1)

	if deleted {
		return []string{"DEL", key}
	}
	return []string{"PEXPIREAT", key, ms(at)}
}

// TTL key -> seconds left, -1 means no expiry or -2 means no such key
func cmdTTL(st *Store, w *Writer, args []string) []string {
	w.Integer(st.TTL(args[1]))
	return nil
}

func cmdGet(st *Store, w *Writer, args []string) []string {
	v, ok, err := st.GetString(args[1])
	if err != nil {
		replyErr(w, err)
		return nil
	}
	if !ok {
		w.Null()
		return nil
	}
	w.Bulk(v)
	return nil
}

func cmdDel(st *Store, w *Writer, args []string) []string {
	n := st.Delete(args[1:]...)
	w.Integer(int64(n))
	if n == 0 {
		return nil // nothing changes, nothing to log
	}
	return args
}

func cmdExists(st *Store, w *Writer, args []string) []string {
	w.Integer(int64(st.Exists(args[1:]...)))
	return nil
}

func cmdDBSize(st *Store, w *Writer, _ []string) []string {
	w.Integer(int64(st.Len()))
	return nil
}

// The log record is NOT "INCR key": it is the resulting state,
// SET key <new value> [PXAT deadline]. A state record gives the same result
// whatever is in the store when it is replayed, so it cannot go wrong if,
// say, the key had already expired when the log is read back
func cmdIncr(st *Store, w *Writer, args []string) []string {
	n, at, err := st.incr(args[1])
	if err != nil {
		replyErr(w, err)
		return nil
	}
	w.Integer(n)
	rec := []string{"SET", args[1], strconv.FormatInt(n, 10)}
	if !at.IsZero() {
		rec = append(rec, "PXAT", ms(at))
	}
	return rec
}

// TYPE KEY -> +string, +list, +hash or +none
func cmdType(st *Store, w *Writer, args []string) []string {
	w.SimpleString(st.Type(args[1]))
	return nil
}

func cmdLPush(st *Store, w *Writer, args []string) []string {
	return pushCmd(st, w, args, true)
}

func cmdRPush(st *Store, w *Writer, args []string) []string {
	return pushCmd(st, w, args, false)
}

// LPUSH/RPUSH key value [value ...] -> :new Length
func pushCmd(st *Store, w *Writer, args []string, left bool) []string {
	n, err := st.Push(args[1], left, args[2:]...)
	if err != nil {
		replyErr(w, err)
		return nil
	}
	w.Integer(int64(n))
	return args
}

func cmdLPop(st *Store, w *Writer, args []string) []string {
	return popCmd(st, w, args, true)
}

func cmdRPop(st *Store, w *Writer, args []string) []string {
	return popCmd(st, w, args, false)
}

// LPOP/RPOP key -> element or nil if key don't exist
func popCmd(st *Store, w *Writer, args []string, left bool) []string {
	v, ok, err := st.Pop(args[1], left)
	if err != nil {
		replyErr(w, err)
		return nil
	}
	if !ok {
		w.Null()
		return nil // nothing changed, nothing to log
	}
	w.Bulk(v)
	return args
}

func cmdLLen(st *Store, w *Writer, args []string) []string {
	n, err := st.LLen(args[1])
	if err != nil {
		replyErr(w, err)
		return nil
	}
	w.Integer(int64(n))
	return nil
}

// LRANGE key start stop. Like Redis, the two indexes are parsed before the key is looked at,
// so a bad index wins over a wrong type
func cmdLRange(st *Store, w *Writer, args []string) []string {
	start, err1 := strconv.ParseInt(args[2], 10, 64)
	stop, err2 := strconv.ParseInt(args[3], 10, 64)
	if err1 != nil || err2 != nil {
		replyErr(w, ErrNotInteger)
		return nil
	}

	items, err := st.LRange(args[1], start, stop)
	if err != nil {
		replyErr(w, err)
		return nil
	}
	writeArray(w, items)
	return nil
}

func writeArray(w *Writer, items []string) {
	w.ArrayHeader(len(items))
	for _, it := range items {
		w.Bulk(it)
	}
}

// HSET key field value [field value ...] -> :number of NEW fields
func cmdHSet(st *Store, w *Writer, args []string) []string {
	if (len(args)-2)%2 != 0 { // field without a value
		wrongArgs(w, "hset")
		return nil
	}
	added, err := st.HSet(args[1], args[2:])
	if err != nil {
		replyErr(w, err)
		return nil
	}
	w.Integer(int64(added))
	return args
}

func cmdHGet(st *Store, w *Writer, args []string) []string {
	v, ok, err := st.HGet(args[1], args[2])
	if err != nil {
		replyErr(w, err)
		return nil
	}
	if !ok {
		w.Null()
		return nil
	}
	w.Bulk(v)
	return nil
}

// HDEL key field [field ...] -> :number of fields removed
func cmdHDel(st *Store, w *Writer, args []string) []string {
	n, err := st.HDel(args[1], args[2:]...)
	if err != nil {
		replyErr(w, err)
		return nil
	}
	w.Integer(int64(n))
	if n == 0 {
		return nil
	}
	return args
}

func cmdHGetAll(st *Store, w *Writer, args []string) []string {
	items, err := st.HGetAll(args[1])
	if err != nil {
		replyErr(w, err)
		return nil
	}
	writeArray(w, items)
	return nil
}

func cmdHLen(st *Store, w *Writer, args []string) []string {
	n, err := st.HLen(args[1])
	if err != nil {
		replyErr(w, err)
		return nil
	}
	w.Integer(int64(n))
	return nil
}
