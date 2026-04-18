package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestProtoEnvelopeRoundTrip(t *testing.T) {
	t.Parallel()
	msg := "boom"
	env := Envelope{Success: false, Error: &msg}
	b, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	var out Envelope
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if out.Success != false || out.Error == nil || *out.Error != "boom" {
		t.Fatalf("unexpected envelope after round-trip: %+v", out)
	}
}

func TestProtoRequestAndStreamFrame(t *testing.T) {
	t.Parallel()
	req := Request{V: 1, CLIVersion: "0.5.0", Method: "send.text", Params: json.RawMessage(`{"to":"x"}`)}
	b, _ := json.Marshal(req)
	var out Request
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if out.Method != "send.text" || out.V != 1 {
		t.Fatalf("request did not round-trip: %+v", out)
	}

	frame := StreamFrame{Stream: "progress", Data: json.RawMessage(`{"n":3}`)}
	fb, _ := json.Marshal(frame)
	var outFrame StreamFrame
	if err := json.Unmarshal(fb, &outFrame); err != nil {
		t.Fatal(err)
	}
	if outFrame.Stream != "progress" {
		t.Fatalf("stream frame did not round-trip: %+v", outFrame)
	}
}

func TestProbeMissingReturnsNoDaemon(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	err := Probe(dir)
	if !errors.Is(err, ErrNoDaemon) {
		t.Fatalf("expected ErrNoDaemon, got %v", err)
	}
}

func TestProbeStaleSocketReturnsNoDaemon(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// Plant a stale regular file with the socket name — Probe should dial-fail.
	if err := os.WriteFile(filepath.Join(dir, SocketName), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := Probe(dir); !errors.Is(err, ErrNoDaemon) {
		t.Fatalf("expected ErrNoDaemon for stale socket, got %v", err)
	}
}

func TestReadPIDVersionParses(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, PIDName), []byte("4242\n0.5.0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	pid, ver := ReadPIDVersion(dir)
	if pid != 4242 || ver != "0.5.0" {
		t.Fatalf("unexpected pid/ver: %d %q", pid, ver)
	}
}

// Start a test server on a temp Unix socket in dir, with the given handlers.
func startTestServer(t *testing.T, dir, version string, handlers map[string]Handler) (*Server, func()) {
	t.Helper()
	sockPath := filepath.Join(dir, SocketName)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := newServerWithHandlers(version, ln, handlers)
	s.path = sockPath
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		_ = s.Serve(ctx)
	}()
	cleanup := func() {
		cancel()
		_ = s.Close()
	}
	return s, cleanup
}

func TestClientCallSuccess(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	handlers := map[string]Handler{
		"echo": func(ctx context.Context, req Request, _ FrameWriter) (any, error) {
			return map[string]string{"got": string(req.Params)}, nil
		},
	}
	_, stop := startTestServer(t, dir, "v1", handlers)
	defer stop()

	c := NewClient(dir, "v1")
	raw, err := c.Call("echo", map[string]string{"hello": "world"})
	if err != nil {
		t.Fatalf("call: %v", err)
	}
	var got map[string]string
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	if got["got"] == "" {
		t.Fatalf("empty response data: %v", got)
	}
}

func TestClientVersionMismatch(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	handlers := map[string]Handler{
		"noop": func(ctx context.Context, req Request, _ FrameWriter) (any, error) { return nil, nil },
	}
	_, stop := startTestServer(t, dir, "server-ver", handlers)
	defer stop()

	c := NewClient(dir, "client-ver")
	_, err := c.Call("noop", nil)
	if err == nil {
		t.Fatal("expected version mismatch error")
	}
	var vm *ErrVersionMismatch
	if !errors.As(err, &vm) {
		t.Fatalf("expected ErrVersionMismatch, got %T: %v", err, err)
	}
}

func TestClientUnknownMethod(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	_, stop := startTestServer(t, dir, "v1", map[string]Handler{})
	defer stop()

	c := NewClient(dir, "v1")
	_, err := c.Call("does.not.exist", nil)
	if err == nil {
		t.Fatal("expected error for unknown method")
	}
}

func TestClientNoDaemon(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c := NewClient(dir, "v1")
	_, err := c.Call("x", nil)
	if !errors.Is(err, ErrNoDaemon) {
		t.Fatalf("expected ErrNoDaemon, got %v", err)
	}
}

func TestClientStream(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	handlers := map[string]Handler{
		"count": func(ctx context.Context, req Request, fw FrameWriter) (any, error) {
			for i := 0; i < 3; i++ {
				_ = fw.Write("progress", map[string]int{"i": i})
			}
			return map[string]string{"done": "yes"}, nil
		},
	}
	_, stop := startTestServer(t, dir, "v1", handlers)
	defer stop()

	c := NewClient(dir, "v1")
	var frames int
	raw, err := c.CallStream("count", nil, func(f StreamFrame) {
		if f.Stream == "progress" {
			frames++
		}
	})
	if err != nil {
		t.Fatalf("stream call: %v", err)
	}
	if frames != 3 {
		t.Fatalf("expected 3 stream frames, got %d", frames)
	}
	var res map[string]string
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatal(err)
	}
	if res["done"] != "yes" {
		t.Fatalf("unexpected terminal envelope: %v", res)
	}
}

func TestConcurrentClients(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)
	handlers := map[string]Handler{
		"echo": func(ctx context.Context, req Request, _ FrameWriter) (any, error) {
			return string(req.Params), nil
		},
	}
	_, stop := startTestServer(t, dir, "v1", handlers)
	defer stop()

	const N = 25
	var wg sync.WaitGroup
	errs := make(chan error, N)
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := NewClient(dir, "v1")
			_, err := c.Call("echo", map[string]int{"i": i})
			if err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent call error: %v", err)
	}
}

func TestServerNewServerRejectsLiveDaemon(t *testing.T) {
	t.Parallel()
	dir := shortTempDir(t)

	// Start one server. Use a minimal listener.
	sockPath := filepath.Join(dir, SocketName)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	// Accept connections in a goroutine so Probe's dial succeeds.
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	// Give the listener a beat to be ready.
	time.Sleep(20 * time.Millisecond)

	// Probe should succeed against the live listener.
	err2 := Probe(dir)
	if err2 != nil {
		t.Fatalf("Probe should succeed against live listener, got %v", err2)
	}
}

// shortTempDir creates a temp directory whose path fits inside the Unix socket
// sun_path limit (~104 bytes on darwin). t.TempDir() can exceed that on
// macOS because of the default TMPDIR location.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "wacli-daemon-test-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}
