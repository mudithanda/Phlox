package main

import (
	"bufio"
	"errors"
	"io"
	"log"
	"net"
	"sync"
	"time"
)

// server accepts TCP connections and handles each one in its own goroutine
type Server struct {
	addr     string
	listener net.Listener
	wg       sync.WaitGroup
	store    *Store // shared by every connection

	// aof is nil when persistence is off. execMu makes "apply to the store"
	// and "append to the log" one step, so the log order is exactly the
	// order the store applied the commands
	aof    *AOF
	execMu sync.Mutex

	// testHook, when set, runs between applying a command and logging it.
	// Production leaves it nil. Tests use it to widen that window (like the
	// injectable clock, it is a seam that makes a timing bug testable)
	testHook func()
}

func NewServer(addr string) *Server {
	return &Server{
		addr:  addr,
		store: NewStore(),
	}
}

// EnableAOF turns persistence on: it replays the file into the store, then opens it for appending
// Call it before Start
func (s *Server) EnableAOF(path string, policy FsyncPolicy) error {
	n, err := ReplayAOF(path, s.store)
	if err != nil {
		return err
	}
	log.Printf("AOF: replayed %d commands from %s", n, path)
	a, err := OpenAOF(path, policy)
	if err != nil {
		return err
	}
	s.aof = a
	return nil
}

// exec runs one command and logs it. The lock covers both steps.
// The reply is only buffered in w; handleConn flushes it after exec returns, so a
// client never sees "OK" for a write that was not logged
func (s *Server) exec(w *Writer, args []string) error {
	s.execMu.Lock()
	defer s.execMu.Unlock()

	// Command that can create a key log "DEL KEY" first when the key ia not there yet.
	// At runtime an expired key counts as missing, but replay keeps expired keys, so without the
	// DEL the command would pile onto a stale leftover instead of starting from empty.
	creates := ""
	if s.aof != nil {
		creates = createsKey(args)
	}
	existed := creates != "" && s.store.Exists(creates) > 0

	rec := execute(s.store, w, args)
	if s.testHook != nil {
		s.testHook()
	}
	if rec == nil || s.aof == nil {
		return nil
	}
	if creates != "" && !existed {
		return s.aof.AppendMany([][]string{{"DEL", creates}, rec})
	}
	return s.aof.Append(rec)
}

// Start begins listening and returns immediately
// connections are accepted in the background.

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.listener = ln
	s.store.StartSweeper(100 * time.Millisecond)
	log.Printf("listening on %s", ln.Addr())

	s.wg.Add(1) // accept loop is now one tracked task.
	go s.acceptLoop()
	return nil
}

// Addr returns the real address (useful when addr was ":0").
func (s *Server) Addr() string {
	return s.listener.Addr().String()
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			// Accept fails once Close() closes the listener -> time to stop.
			return
		}
		s.wg.Add(1)
		go s.handleConn(conn)
	}
}

// handleConn serves one client: read a command, run it, send the reply
// repeat until the client leaves or sends something invalid.
func (s *Server) handleConn(conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()
	remote := conn.RemoteAddr()
	log.Printf("client connected: %s", remote)
	defer log.Printf("client disconnected: %s", remote)

	// The bufio.Reader sits between the socket and the parser. It keeps
	// bytes that arrived early (the start of the next command) so they are not lost between ReadCommand calls.

	r := bufio.NewReader(conn)
	w := NewWriter(conn)

	for {
		args, err := ReadCommand(r)
		if err != nil {
			var pe *ProtocolError
			switch {
			case errors.As(err, &pe):
				// The stream is out of sync and cannot be recovered
				// tell the client why, then hang up.
				w.Error("ERR Protocol error: " + pe.Msg)
				w.Flush()
			case err != io.EOF:
				log.Printf("client %s: %v", remote, err)
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		if err := s.exec(w, args); err != nil {
			// The write is applied but could not be logged
			//  Drop the connection without a reply rather than claim success
			log.Printf("client %s: AOF write failed: %v", remote, err)
			return
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}

// Close stops accepting new connections and stops expiry sweeper
// and flushes the AOF to disk. Safe to call more than once
func (s *Server) Close() {
	s.listener.Close()
	s.store.Close()

	if s.aof != nil {
		if err := s.aof.Close(); err != nil {
			log.Printf("closing AOF: %v", err)
		}
	}
}
