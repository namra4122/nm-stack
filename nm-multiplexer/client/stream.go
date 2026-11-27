package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/term"

	"github.com/namra4122/nm-multiplexer/internal/telemetry"
)

// streamProtocol must match the server's Upgrade token.
const streamProtocol = "nmux-stream"

// statsInterval is how often the status bar asks the server for /memory.
const statsInterval = 300 * time.Millisecond

// runStream holds one long-lived connection to the server for the whole
// session. The terminal stays in normal (cooked) mode: you type a line, the
// line discipline echoes and edits it, and Enter sends it. ^D ends the session
// cleanly, ^C ends it straight away.
//
// Three things run at once:
//
//	stdin → socket          (main input goroutine, one span per chunk)
//	socket → screen         (greeting and acks from the server)
//	/memory every 300ms → status bar on the bottom row
func runStream(ctx context.Context) (err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ctx, span := tracer.Start(ctx, "client.stream")
	defer func() {
		telemetry.RecordError(span, err)
		span.End()
	}()
	started := time.Now()

	conn, fromServer, err := dialStream(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	scr := newScreen(os.Stdout)
	defer scr.Close()

	serverDone := make(chan error, 1)
	go func() {
		_, err := io.Copy(scr, fromServer)
		serverDone <- err
	}()

	go pollStats(ctx, span.SpanContext(), newHTTPClient(statsInterval), scr, started)

	// io.Copy calls Write once per read from stdin, so every chunk you send
	// becomes one stream.send span. It is not waited on when the session ends
	// some other way: os.Stdin.Read cannot be interrupted.
	inputDone := make(chan error, 1)
	go func() {
		_, err := io.Copy(&tracedWriter{ctx: ctx, w: conn}, os.Stdin)
		inputDone <- err
	}()

	select {
	case <-ctx.Done():
		span.AddEvent("stream.interrupted")
		return nil
	case err := <-serverDone:
		span.AddEvent("stream.server_closed")
		return err
	case err := <-inputDone:
		if err != nil {
			return err
		}
		// ^D: half-close so the server reads EOF, then let its last acks
		// drain until it closes its side.
		span.AddEvent("stream.input_closed")
		if uc, ok := conn.(*net.UnixConn); ok {
			uc.CloseWrite()
		}
		select {
		case err := <-serverDone:
			return err
		case <-time.After(2 * time.Second):
			return fmt.Errorf("server did not close the stream after EOF")
		}
	}
}

// dialStream connects to the Unix socket and upgrades to the stream protocol.
// The traceparent header carries the client.stream span across, so the
// server's handler.stream and stream.recv spans land in the same trace.
//
// It returns a bufio.Reader for the server side because http.ReadResponse
// may have read past the 101 header into the greeting; those bytes live in
// the reader's buffer, and reading conn directly would lose them.
func dialStream(ctx context.Context) (_ net.Conn, _ *bufio.Reader, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://unix/stream", nil)
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", streamProtocol)
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(req.Header))

	ctx, span := tracer.Start(ctx, "stream.dial")
	defer func() {
		telemetry.RecordError(span, err)
		span.End()
	}()

	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return nil, nil, err
	}
	if err := req.Write(conn); err != nil {
		conn.Close()
		return nil, nil, err
	}
	br := bufio.NewReader(conn)
	res, err := http.ReadResponse(br, req)
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	span.SetAttributes(attribute.Int("response.status", res.StatusCode))
	if res.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(res.Body, 512))
		conn.Close()
		return nil, nil, fmt.Errorf("upgrade refused: %s: %s", res.Status, body)
	}
	return conn, br, nil
}

// tracedWriter wraps the socket so each chunk sent gets a span holding its
// raw bytes. Unlike the local shell mode, this records what you type; that is
// the point of this milestone, but don't type secrets into it.
type tracedWriter struct {
	ctx context.Context
	w   io.Writer
}

func (t *tracedWriter) Write(p []byte) (n int, err error) {
	_, span := tracer.Start(t.ctx, "stream.send")
	defer func() {
		telemetry.RecordError(span, err)
		span.End()
	}()
	span.SetAttributes(attribute.String("data.quoted", strconv.Quote(string(p))))
	telemetry.RecordPayload(span, "data", p)
	return t.w.Write(p)
}

// serverStats mirrors the server's /memory response.
type serverStats struct {
	HeapBytes     uint64  `json:"heap_bytes"`
	SysBytes      uint64  `json:"sys_bytes"`
	LogBytes      int64   `json:"log_bytes"`
	UptimeSeconds float64 `json:"uptime_seconds"`
}

// pollStats refreshes the status bar until ctx is cancelled. It uses ordinary
// short HTTP requests on separate connections, alongside the stream.
func pollStats(ctx context.Context, session trace.SpanContext, client *http.Client, scr *screen, started time.Time) {
	tick := time.NewTicker(statsInterval)
	defer tick.Stop()
	for {
		st, err := fetchStats(ctx, session, client)
		scr.SetStatus(formatStatus(st, err, time.Since(started)))
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// fetchStats makes one traced /memory request. Each poll is its own trace,
// linked to the session span rather than nested in it: at ~200 polls a minute
// the session trace would otherwise be buried in poll spans and grow too big
// for Jaeger to show comfortably.
func fetchStats(ctx context.Context, session trace.SpanContext, client *http.Client) (st serverStats, err error) {
	ctx, span := tracer.Start(ctx, "client.stats",
		trace.WithNewRoot(),
		trace.WithLinks(trace.Link{SpanContext: session}),
	)
	defer func() {
		telemetry.RecordError(span, err)
		span.End()
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://unix/memory", nil)
	if err != nil {
		return st, err
	}
	res, err := client.Do(req)
	if err != nil {
		return st, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return st, fmt.Errorf("/memory: %s", res.Status)
	}
	if err := json.NewDecoder(res.Body).Decode(&st); err != nil {
		return st, err
	}
	span.SetAttributes(
		attribute.Int64("server.heap_bytes", int64(st.HeapBytes)),
		attribute.Int64("server.sys_bytes", int64(st.SysBytes)),
		attribute.Int64("server.log_bytes", st.LogBytes),
		attribute.Float64("server.uptime_seconds", st.UptimeSeconds),
	)
	return st, nil
}

func formatStatus(st serverStats, err error, session time.Duration) string {
	if err != nil {
		return fmt.Sprintf(" server stats unavailable: %v │ session %s ", err, session.Truncate(time.Second))
	}
	uptime := time.Duration(st.UptimeSeconds * float64(time.Second)).Truncate(time.Second)
	return fmt.Sprintf(" server heap %s · sys %s │ log %s │ server up %s │ session %s ",
		humanBytes(int64(st.HeapBytes)), humanBytes(int64(st.SysBytes)),
		humanBytes(st.LogBytes), uptime, session.Truncate(time.Second))
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGT"[exp])
}

// screen serialises writes to the terminal and keeps a status bar on the
// bottom row. It uses a scroll region (DECSTBM, ESC[top;bottom r): the
// terminal only scrolls rows 1..N-1, so server messages and your typing scroll
// above the bar and never over it. Drawing the bar saves the cursor (ESC 7),
// jumps to row N, redraws, and restores the cursor (ESC 8), so a line you are
// halfway through typing is left where it was.
type screen struct {
	mu   sync.Mutex
	f    *os.File
	fd   int
	tty  bool
	rows int // rows the scroll region was last set for; 0 = not set
}

func newScreen(f *os.File) *screen {
	s := &screen{f: f, fd: int(f.Fd())}
	s.tty = term.IsTerminal(s.fd)
	if s.tty {
		// Start on a clean screen with the cursor at the top-left, inside
		// the scroll region.
		s.f.WriteString("\x1b[2J\x1b[H")
		s.layout()
	}
	return s
}

// layout (re)sets the scroll region when the window height changes. Called
// with mu held or before other goroutines start.
func (s *screen) layout() (cols int) {
	cols, rows, err := term.GetSize(s.fd)
	if err != nil || rows < 2 {
		return 0
	}
	if rows != s.rows {
		s.rows = rows
		fmt.Fprintf(s.f, "\x1b7\x1b[1;%dr\x1b8", rows-1)
	}
	return cols
}

func (s *screen) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.f.Write(p)
}

// SetStatus draws text on the status row, in reverse video, cut to the
// window width so it never wraps into the scroll region.
func (s *screen) SetStatus(text string) {
	if !s.tty {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cols := s.layout()
	if s.rows == 0 {
		return
	}
	if r := []rune(text); cols > 0 && len(r) > cols {
		text = string(r[:cols])
	}
	fmt.Fprintf(s.f, "\x1b7\x1b[%d;1H\x1b[2K\x1b[7m%s\x1b[0m\x1b8", s.rows, text)
}

// Close gives the terminal back: full-screen scrolling again, the status row
// cleared, and the cursor on the bottom row so the shell prompt lands there.
func (s *screen) Close() {
	if !s.tty {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rows > 0 {
		fmt.Fprintf(s.f, "\x1b[r\x1b[%d;1H\x1b[2K", s.rows)
	}
}
