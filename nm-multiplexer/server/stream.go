// stream.go: the long-lived stream between client and server, and the shell
// the server runs behind it (roadmap milestones 1 and 2).
//
// The client opens the stream with an HTTP Upgrade, as WebSockets do:
//
//	client → GET /stream  Upgrade: nmux-stream, Nmux-Rows/Cols/Term, traceparent
//	server ← HTTP/1.1 101 Switching Protocols
//	server ← "greetings master, welcome to the dungeon\r\n"
//	client → raw keystrokes   → (traced, logged) → PTY master → bash
//	client ← bash's output    ← PTY master
//
// After the 101 the server hijacks the connection: net/http lets go of the
// socket, and from then on it is a plain two-way byte pipe owned by this
// handler until one side closes it.
//
// The server owns the PTY master, so the server decides when bash gets
// SIGHUP. The client is now only a pipe between your terminal and the socket.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/creack/pty"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/namra4122/nm-multiplexer/internal/telemetry"
)

const (
	streamProtocol = "nmux-stream"
	// \r\n because the client's terminal is in raw mode: nothing turns a bare
	// \n into "next line, column 0" any more. bash's output already has \r\n,
	// added by the PTY's own line discipline (ONLCR).
	greeting = "greetings master, welcome to the dungeon\r\n"
)

// shellCommand is what each stream runs. A variable so tests can start bash
// without your rc files.
var shellCommand = []string{"bash", "-l"}

// streamLog is the append-only record of every chunk a client sent. One line
// per chunk: RFC 3339 timestamp, connection id, then the bytes Go-quoted, so
// control bytes such as \x1b or \x03 stay visible instead of messing up your
// terminal when you `tail -f` the file.
type streamLog struct {
	mu   sync.Mutex
	f    *os.File
	size int64
}

func openStreamLog(path string) (*streamLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return &streamLog{f: f, size: info.Size()}, nil
}

// Append writes one line. The mutex keeps lines from two clients whole, and
// keeps size in step with the file without a Stat per /memory request.
func (l *streamLog) Append(ts time.Time, id string, data []byte) error {
	line := fmt.Sprintf("%s %s %q\n", ts.UTC().Format(time.RFC3339Nano), id, data)
	l.mu.Lock()
	defer l.mu.Unlock()
	n, err := l.f.WriteString(line)
	l.size += int64(n)
	return err
}

func (l *streamLog) Size() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size
}

func (l *streamLog) Close() error { return l.f.Close() }

// stream upgrades the request into a long-lived stream. Its span (and the
// otelhttp span around it) lasts for the whole session, and joins the
// client's trace through the traceparent header on the upgrade request.
func (a *app) stream(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracer.Start(r.Context(), "handler.stream")
	defer span.End()

	if !strings.EqualFold(r.Header.Get("Upgrade"), streamProtocol) {
		http.Error(w, "expected Upgrade: "+streamProtocol, http.StatusUpgradeRequired)
		return
	}

	// Hijack: from here on net/http no longer reads or writes this socket,
	// and it no longer counts it as active (srv.Shutdown will not wait for
	// it), so app.streams tracks it instead.
	conn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		telemetry.RecordError(span, fmt.Errorf("hijack: %w", err))
		http.Error(w, "streaming not supported", http.StatusInternalServerError)
		return
	}
	a.streams.Add(1)
	defer a.streams.Done()
	defer conn.Close()
	// ctx comes from the server's BaseContext, which is cancelled on
	// SIGINT/SIGTERM. Closing the socket then makes the blocked Read in
	// serveStream return, so the session ends instead of hanging shutdown.
	defer context.AfterFunc(ctx, func() { conn.Close() })()

	id := "conn-" + strconv.FormatInt(a.nextConn.Add(1), 10)
	span.SetAttributes(attribute.String("stream.id", id))

	fmt.Fprintf(rw, "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: %s\r\n\r\n", streamProtocol)
	rw.WriteString(greeting)
	if err := rw.Flush(); err != nil {
		telemetry.RecordError(span, fmt.Errorf("sending greeting: %w", err))
		return
	}
	span.AddEvent("stream.greeted")

	cmd, ptmx, err := startShell(r.Header)
	if err != nil {
		telemetry.RecordError(span, fmt.Errorf("starting shell: %w", err))
		fmt.Fprintf(conn, "nmux: cannot start shell: %v\r\n", err)
		return
	}
	rows, cols, _ := pty.Getsize(ptmx)
	span.AddEvent("pty.started", trace.WithAttributes(
		attribute.String("cmd", cmd.Path),
		attribute.Int("pid", cmd.Process.Pid),
		attribute.Int("rows", rows), attribute.Int("cols", cols),
	))

	// Read through rw.Reader, not conn: bytes the client sent right behind
	// its request may already sit in net/http's read buffer.
	err = a.pipeShell(ctx, id, rw.Reader, conn, ptmx, cmd)
	telemetry.RecordError(span, err)

	// Close the master: if bash is somehow still running, the kernel hangs up
	// its terminal and it gets SIGHUP. Then reap it so it does not linger as
	// a zombie, and record how it ended.
	ptmx.Close()
	werr := cmd.Wait()
	span.AddEvent("shell.exited", trace.WithAttributes(
		attribute.Int("exit_code", cmd.ProcessState.ExitCode()),
		attribute.String("state", cmd.ProcessState.String()),
	))
	if werr != nil {
		var exitErr *exec.ExitError
		if !errors.As(werr, &exitErr) {
			telemetry.RecordError(span, fmt.Errorf("waiting for shell: %w", werr))
		}
	}
	span.AddEvent("stream.closed")
}

// startShell starts shellCommand on a new PTY, sized from the client's
// Nmux-Rows/Nmux-Cols headers (default 24x80) so bash knows the window size
// from its first prompt. TERM comes from the client too: it describes the
// client's terminal, which is where bash's escape sequences end up.
func startShell(h http.Header) (*exec.Cmd, *os.File, error) {
	size := &pty.Winsize{Rows: 24, Cols: 80}
	if v, err := strconv.ParseUint(h.Get("Nmux-Rows"), 10, 16); err == nil && v > 0 {
		size.Rows = uint16(v)
	}
	if v, err := strconv.ParseUint(h.Get("Nmux-Cols"), 10, 16); err == nil && v > 0 {
		size.Cols = uint16(v)
	}
	termName := h.Get("Nmux-Term")
	if termName == "" {
		termName = "xterm-256color"
	}

	cmd := exec.Command(shellCommand[0], shellCommand[1:]...)
	cmd.Env = append(os.Environ(), "TERM="+termName)
	ptmx, err := pty.StartWithSize(cmd, size)
	return cmd, ptmx, err
}

// handleChunk is one trip round the input copy: trace the bytes, append them
// to the log, and write them to w (the PTY master, so bash receives them).
// Each chunk gets its own child span, so Jaeger shows the session as a
// timeline of what was typed.
func (a *app) handleChunk(ctx context.Context, id string, w io.Writer, data []byte) (err error) {
	_, span := tracer.Start(ctx, "stream.recv")
	defer func() {
		telemetry.RecordError(span, err)
		span.End()
	}()
	span.SetAttributes(
		attribute.String("stream.id", id),
		attribute.String("data.quoted", strconv.Quote(string(data))),
	)
	telemetry.RecordPayload(span, "data", data)

	if err := a.log.Append(time.Now(), id, data); err != nil {
		return fmt.Errorf("writing stream log: %w", err)
	}
	span.SetAttributes(attribute.Int64("log.size", a.log.Size()))

	if _, err := w.Write(data); err != nil {
		return fmt.Errorf("writing to pty: %w", err)
	}
	return nil
}

// serveStream is the input copy (your milestone 1 loop). It reads whatever
// the client sends, in whatever sized pieces the kernel hands over, passes
// each piece to handleChunk (which writes it to w, the PTY), and keeps going
// until the client is gone. It returns nil when the client closes its end normally, and an
// error for anything else.
func (a *app) serveStream(ctx context.Context, id string, r io.Reader, w io.Writer) error {
	buf := make([]byte, 4096)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			if chunkErr := a.handleChunk(ctx, id, w, buf[:n]); chunkErr != nil {
				return chunkErr
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading stream: %w", err)
		}
	}
}

// pipeShell runs the two copies between the client and bash, and returns
// once BOTH have stopped:
//
//	input:  client (r) → serveStream → handleChunk → ptmx → bash
//	output: bash → ptmx → conn → client
//
// Either side can end first, and the other copy is then still blocked in a
// Read that has to be woken:
//
//   - bash exits (`exit`, ^D): reading ptmx fails (EIO or EOF). The client is
//     still connected and the input copy is blocked reading conn.
//   - the client leaves (closed, killed, or server shutdown closing conn):
//     serveStream returns. bash is still running and the output copy is
//     blocked reading ptmx.
//
// Your tools: closing conn wakes a Read on conn (sockets use Go's poller).
// Closing ptmx does NOT wake a Read on ptmx on macOS (creack/pty opens it as
// a plain blocking fd), but bash exiting does: once the last holder of the
// PTY slave is gone, the master read fails. cmd.Process.Signal sends bash a
// signal; SIGHUP is what a terminal hang-up means to a shell.
//
// The caller closes ptmx and calls cmd.Wait after this returns.
func (a *app) pipeShell(ctx context.Context, id string, r io.Reader, conn net.Conn, ptmx *os.File, cmd *exec.Cmd) error {
	var (
		wg    sync.WaitGroup
		inErr error // written before wg.Done, read after wg.Wait
	)
	wg.Add(1)

	// Input copy: client (r) → serveStream → ptmx → bash.
	go func() {
		defer wg.Done()
		inErr = a.serveStream(ctx, id, r, ptmx)

		// The client is gone: hang up this connection's bash (cmd is per
		// connection), so the output copy's ptmx.Read fails and returns. If
		// bash already exited this hits an unreaped zombie and does nothing;
		// the caller's cmd.Wait runs only after pipeShell returns.
		if cmd != nil && cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGHUP)
		}
	}()

	// Output copy: bash → ptmx → conn → client, for the whole session.
	_, outErr := io.Copy(conn, ptmx)

	_ = conn.Close()

	wg.Wait()

	if outErr != nil && !errors.Is(outErr, syscall.EIO) {
		return outErr
	}

	if inErr != nil && !errors.Is(inErr, net.ErrClosed) {
		return inErr
	}

	return nil
}
