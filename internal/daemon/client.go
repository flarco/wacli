package daemon

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// ErrNoDaemon is returned by Dial when no daemon is listening. Callers should
// fall back to the local (direct) backend.
var ErrNoDaemon = errors.New("daemon not running")

// ErrVersionMismatch is returned when the daemon rejects our cli_version. Do
// not fall back to local in this case — the daemon holds the store lock.
type ErrVersionMismatch struct {
	Message string
}

func (e *ErrVersionMismatch) Error() string { return e.Message }

// Client is a single-connection RPC client. Each Call/CallStream uses one
// underlying connection (one request per connection = simple framing).
type Client struct {
	storeDir   string
	cliVersion string

	// mu serializes Dial/Close on the sentinel connection used only to verify
	// liveness. Per-call connections are independent.
	mu sync.Mutex
}

// NewClient builds a Client bound to a store directory and CLI version. It
// does not open a connection.
func NewClient(storeDir, cliVersion string) *Client {
	return &Client{storeDir: storeDir, cliVersion: cliVersion}
}

// SocketPath returns the expected Unix socket path for a store dir.
func SocketPath(storeDir string) string {
	return filepath.Join(storeDir, SocketName)
}

// PIDPath returns the daemon PID file path for a store dir.
func PIDPath(storeDir string) string {
	return filepath.Join(storeDir, PIDName)
}

// Probe returns nil if a daemon is listening and accepting connections on the
// socket in storeDir. Returns ErrNoDaemon if the socket is missing or dead.
// Callers typically use Probe to decide whether to route through the daemon.
func Probe(storeDir string) error {
	path := SocketPath(storeDir)
	if _, err := os.Stat(path); err != nil {
		return ErrNoDaemon
	}
	conn, err := net.DialTimeout("unix", path, 500*time.Millisecond)
	if err != nil {
		return ErrNoDaemon
	}
	_ = conn.Close()
	return nil
}

// Call sends a one-shot RPC and returns the decoded Data from the response
// envelope. On version mismatch it returns *ErrVersionMismatch.
func (c *Client) Call(method string, params any) (json.RawMessage, error) {
	return c.CallStream(method, params, nil)
}

// CallStream sends an RPC. If onFrame is non-nil, intermediate StreamFrames
// are delivered to it until the final Envelope arrives.
func (c *Client) CallStream(method string, params any, onFrame func(StreamFrame)) (json.RawMessage, error) {
	conn, err := net.Dial("unix", SocketPath(c.storeDir))
	if err != nil {
		return nil, ErrNoDaemon
	}
	defer conn.Close()

	var raw json.RawMessage
	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return nil, fmt.Errorf("encode params: %w", err)
		}
		raw = b
	}
	req := Request{
		V:          ProtocolVersion,
		CLIVersion: c.cliVersion,
		Method:     method,
		Params:     raw,
		Stream:     onFrame != nil,
	}
	enc := json.NewEncoder(conn)
	if err := enc.Encode(req); err != nil {
		return nil, fmt.Errorf("send request: %w", err)
	}

	// Read framed JSON lines. Each line is either a StreamFrame (has "stream")
	// or an Envelope (has "success"). Envelope terminates.
	rd := bufio.NewReader(conn)
	for {
		line, err := rd.ReadBytes('\n')
		if err != nil {
			return nil, fmt.Errorf("read response: %w", err)
		}
		line = trimRight(line)
		if len(line) == 0 {
			continue
		}

		// Peek at keys: try Envelope first (has "success"), else StreamFrame.
		var probe map[string]json.RawMessage
		if err := json.Unmarshal(line, &probe); err != nil {
			return nil, fmt.Errorf("decode frame: %w", err)
		}
		if _, hasSuccess := probe["success"]; hasSuccess {
			var env Envelope
			if err := json.Unmarshal(line, &env); err != nil {
				return nil, fmt.Errorf("decode envelope: %w", err)
			}
			if !env.Success {
				msg := "unknown error"
				if env.Error != nil {
					msg = *env.Error
				}
				if strings.Contains(strings.ToLower(msg), "version mismatch") {
					return nil, &ErrVersionMismatch{Message: msg}
				}
				return nil, errors.New(msg)
			}
			return env.Data, nil
		}
		if _, hasStream := probe["stream"]; hasStream {
			var f StreamFrame
			if err := json.Unmarshal(line, &f); err != nil {
				return nil, fmt.Errorf("decode stream frame: %w", err)
			}
			if onFrame != nil {
				onFrame(f)
			}
			continue
		}
		// Unknown frame — ignore.
	}
}

func trimRight(b []byte) []byte {
	for len(b) > 0 && (b[len(b)-1] == '\n' || b[len(b)-1] == '\r') {
		b = b[:len(b)-1]
	}
	return b
}

// ReadPIDVersion returns the PID and version the daemon wrote into daemon.pid,
// or zero values if unavailable.
func ReadPIDVersion(storeDir string) (int, string) {
	path := PIDPath(storeDir)
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, ""
	}
	parts := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(parts) == 0 {
		return 0, ""
	}
	pid, _ := strconv.Atoi(strings.TrimSpace(parts[0]))
	ver := ""
	if len(parts) > 1 {
		ver = strings.TrimSpace(parts[1])
	}
	return pid, ver
}

// IsProcessAlive reports whether a process with the given PID exists on this
// host. Used to decide if a stale pid/socket should be cleaned up.
func IsProcessAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	p, err := os.FindProcess(pid)
	if err != nil {
		return false
	}
	if err := p.Signal(syscall.Signal(0)); err != nil {
		return false
	}
	return true
}
