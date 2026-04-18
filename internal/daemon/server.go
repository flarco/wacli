package daemon

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"

	"github.com/steipete/wacli/internal/app"
)

// Handler processes a single RPC request. Streaming handlers use the writer
// to emit StreamFrames before returning the final Data. Non-streaming handlers
// ignore the writer.
type Handler func(ctx context.Context, req Request, w FrameWriter) (any, error)

// FrameWriter is passed to streaming handlers for intermediate frames.
type FrameWriter interface {
	Write(kind string, data any) error
}

type noopWriter struct{}

func (noopWriter) Write(string, any) error { return nil }

// Server accepts connections on a Unix socket and dispatches RPCs to registered
// handlers. Exactly one Server is expected per running `wacli listen`.
type Server struct {
	a       *app.App
	version string
	ln      net.Listener
	path    string

	handlers map[string]Handler

	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

// newServerWithHandlers builds a Server with a caller-supplied handler map
// and a pre-bound listener. It is used by tests to exercise framing without
// constructing a full *app.App. Not exported beyond test files.
func newServerWithHandlers(version string, ln net.Listener, handlers map[string]Handler) *Server {
	return &Server{
		version:  version,
		ln:       ln,
		path:     "",
		handlers: handlers,
	}
}

// NewServer creates a server bound to the Unix socket in storeDir. It removes
// stale sockets left behind by a crashed prior daemon. If a live daemon is
// already listening on the socket, it returns an error so the caller can exit.
func NewServer(a *app.App, storeDir, version string) (*Server, error) {
	sockPath := SocketPath(storeDir)
	pidPath := PIDPath(storeDir)

	// If the socket exists, probe it. If a real daemon answers, refuse to start.
	if _, err := os.Stat(sockPath); err == nil {
		if err := Probe(storeDir); err == nil {
			pid, _ := ReadPIDVersion(storeDir)
			if pid > 0 {
				return nil, fmt.Errorf("wacli listen is already running (pid %d)", pid)
			}
			return nil, fmt.Errorf("wacli listen is already running")
		}
		// Check PID file; if the process that wrote it is still alive,
		// something is wrong (socket present but not answering). Fail safe.
		if pid, _ := ReadPIDVersion(storeDir); pid > 0 && IsProcessAlive(pid) {
			return nil, fmt.Errorf("wacli listen is already running (pid %d, stale socket)", pid)
		}
		_ = os.Remove(sockPath)
	}
	_ = os.Remove(pidPath)

	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", sockPath, err)
	}
	if err := os.Chmod(sockPath, 0600); err != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("chmod socket: %w", err)
	}

	if err := os.WriteFile(pidPath, []byte(fmt.Sprintf("%d\n%s\n", os.Getpid(), version)), 0600); err != nil {
		_ = ln.Close()
		_ = os.Remove(sockPath)
		return nil, fmt.Errorf("write pid file: %w", err)
	}

	s := &Server{
		a:       a,
		version: version,
		ln:      ln,
		path:    sockPath,
	}
	s.handlers = s.buildHandlers()
	return s, nil
}

// Serve accepts connections until ctx is cancelled or Close is called.
func (s *Server) Serve(ctx context.Context) error {
	// Close the listener when ctx is cancelled so Accept returns.
	go func() {
		<-ctx.Done()
		_ = s.ln.Close()
	}()

	for {
		conn, err := s.ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				s.wg.Wait()
				return nil
			}
			if ctx.Err() != nil {
				s.wg.Wait()
				return nil
			}
			return err
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			s.serveConn(ctx, c)
		}(conn)
	}
}

// Close stops accepting new connections and removes the socket + pid files.
// Existing connections are allowed to finish.
func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	_ = s.ln.Close()
	_ = os.Remove(s.path)
	_ = os.Remove(PIDPath(storeDirFromSocket(s.path)))
	s.wg.Wait()
	return nil
}

func storeDirFromSocket(sockPath string) string {
	// daemon.sock always sits at the root of the store dir.
	return strings.TrimSuffix(sockPath, string(os.PathSeparator)+SocketName)
}

func (s *Server) serveConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	rd := bufio.NewReader(conn)
	line, err := rd.ReadBytes('\n')
	if err != nil {
		return
	}
	var req Request
	if err := json.Unmarshal(trimRight(line), &req); err != nil {
		_ = writeEnvelopeErr(conn, fmt.Errorf("decode request: %w", err))
		return
	}

	if req.V != ProtocolVersion {
		_ = writeEnvelopeErr(conn, fmt.Errorf("version mismatch: daemon proto v%d, client proto v%d; restart wacli listen", ProtocolVersion, req.V))
		return
	}
	if req.CLIVersion != s.version {
		_ = writeEnvelopeErr(conn, fmt.Errorf("version mismatch: daemon=%s client=%s; restart wacli listen", s.version, req.CLIVersion))
		return
	}

	h, ok := s.handlers[req.Method]
	if !ok {
		_ = writeEnvelopeErr(conn, fmt.Errorf("unknown method: %s", req.Method))
		return
	}

	fw := FrameWriter(noopWriter{})
	if req.Stream {
		fw = &connFrameWriter{w: conn}
	}

	data, err := h(ctx, req, fw)
	if err != nil {
		_ = writeEnvelopeErr(conn, err)
		return
	}
	_ = writeEnvelopeOK(conn, data)
}

type connFrameWriter struct {
	mu sync.Mutex
	w  net.Conn
}

func (c *connFrameWriter) Write(kind string, data any) error {
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	frame := StreamFrame{Stream: kind, Data: raw}
	b, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, err := c.w.Write(b); err != nil {
		return err
	}
	_, err = c.w.Write([]byte("\n"))
	return err
}

func writeEnvelopeOK(w net.Conn, data any) error {
	var raw json.RawMessage
	if data != nil {
		b, err := json.Marshal(data)
		if err != nil {
			return err
		}
		raw = b
	}
	env := Envelope{Success: true, Data: raw, Error: nil}
	b, err := json.Marshal(env)
	if err != nil {
		return err
	}
	if _, err := w.Write(b); err != nil {
		return err
	}
	_, err = w.Write([]byte("\n"))
	return err
}

func writeEnvelopeErr(w net.Conn, rpcErr error) error {
	msg := rpcErr.Error()
	env := Envelope{Success: false, Data: nil, Error: &msg}
	b, err := json.Marshal(env)
	if err != nil {
		return err
	}
	if _, err := w.Write(b); err != nil {
		return err
	}
	_, err = w.Write([]byte("\n"))
	return err
}
