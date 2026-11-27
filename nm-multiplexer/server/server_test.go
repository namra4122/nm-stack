package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

var spans = tracetest.NewSpanRecorder()

// The global provider can only be delegated once, so install it for all tests.
func TestMain(m *testing.M) {
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	os.Exit(m.Run())
}

// newTestApp gives each test its own stream log in a temp dir.
func newTestApp(t *testing.T) *app {
	t.Helper()
	l, err := openStreamLog(filepath.Join(t.TempDir(), "stream.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return &app{started: time.Now(), log: l}
}

func attr(s sdktrace.ReadOnlySpan, key string) string {
	for _, kv := range s.Attributes() {
		if string(kv.Key) == key {
			return kv.Value.Emit()
		}
	}
	return ""
}

func TestTraceSpansClientMiddlewareServer(t *testing.T) {
	srv := httptest.NewServer(newHandler(newTestApp(t)))
	defer srv.Close()

	ctx, root := otel.Tracer("test").Start(context.Background(), "client.probe")
	client := http.Client{Transport: otelhttp.NewTransport(http.DefaultTransport)}
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/health", nil)
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(res.Body)
	res.Body.Close()
	root.End()

	byName := map[string]sdktrace.ReadOnlySpan{}
	for _, s := range spans.Ended() {
		if s.SpanContext().TraceID() != root.SpanContext().TraceID() {
			continue
		}
		byName[s.Name()] = s
	}
	for _, want := range []string{"client.probe", "server GET /health", "middleware.capture", "handler.health", "encode.json"} {
		if _, ok := byName[want]; !ok {
			t.Errorf("span %q missing from trace; got %v", want, keys(byName))
		}
	}
	if got := attr(byName["middleware.capture"], "response.body"); !strings.Contains(got, `"ok"`) {
		t.Errorf("middleware response.body = %q, want JSON with ok", got)
	}
	if got := attr(byName["encode.json"], "output"); got != `{"status":"ok"}` {
		t.Errorf("encode.json output = %q", got)
	}
}

func TestCaptureRecordsPanicAsException(t *testing.T) {
	h := capture(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/explode", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", rec.Code)
	}
	var span sdktrace.ReadOnlySpan
	for _, s := range spans.Ended() {
		if s.Name() == "middleware.capture" && attr(s, "request.path") == "/explode" {
			span = s
		}
	}
	if span == nil {
		t.Fatal("no middleware span for /explode")
	}
	if span.Status().Code != codes.Error {
		t.Errorf("span status = %v, want Error", span.Status().Code)
	}
	if len(span.Events()) == 0 || span.Events()[0].Name != "exception" {
		t.Errorf("want exception event, got %v", span.Events())
	}
}

func keys(m map[string]sdktrace.ReadOnlySpan) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

// openStream dials the test server and upgrades, the way the client does.
func openStream(t *testing.T, srv *httptest.Server) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	conn.SetDeadline(time.Now().Add(10 * time.Second))

	req, _ := http.NewRequest(http.MethodGet, "http://nmux/stream", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", streamProtocol)
	req.Header.Set("Nmux-Rows", "30")
	req.Header.Set("Nmux-Cols", "100")
	if err := req.Write(conn); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	res, err := http.ReadResponse(br, req)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want 101", res.StatusCode)
	}
	if line, _ := br.ReadString('\n'); line != greeting {
		t.Fatalf("greeting = %q, want %q", line, greeting)
	}
	return conn, br
}

// readUntil reads shell output until want appears.
func readUntil(t *testing.T, br *bufio.Reader, want string) string {
	t.Helper()
	var got strings.Builder
	buf := make([]byte, 1024)
	for !strings.Contains(got.String(), want) {
		n, err := br.Read(buf)
		got.Write(buf[:n])
		if err != nil {
			t.Fatalf("waiting for %q: %v; got %q", want, err, got.String())
		}
	}
	return got.String()
}

func useTestShell(t *testing.T) {
	old := shellCommand
	shellCommand = []string{"bash", "--norc", "--noprofile"}
	t.Cleanup(func() { shellCommand = old })
}

// waitStreams fails the test if the server's stream handlers have not all
// returned (bash reaped, both copies finished) within a few seconds.
func waitStreams(t *testing.T, a *app) {
	t.Helper()
	done := make(chan struct{})
	go func() { a.streams.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("stream handler still running: one copy was never unblocked")
	}
}

// TestStreamRunsShellOnServer: keystrokes reach a bash owned by the server,
// its output comes back, the size header reached the PTY, every input chunk
// is in the log, and `exit` ends the session with EOF at the client.
func TestStreamRunsShellOnServer(t *testing.T) {
	useTestShell(t)
	a := newTestApp(t)
	srv := httptest.NewServer(newHandler(a))
	defer srv.Close()
	conn, br := openStream(t, srv)

	// $((6*7)) and $PPID only expand in bash, so seeing "answer=42" proves the
	// output came from the shell, not from the echo of what we typed.
	io.WriteString(conn, "echo answer=$((6*7)) size=$(stty size) ppid=$PPID\n")
	out := readUntil(t, br, "answer=42")
	if !strings.Contains(out, "size=30 100") {
		t.Errorf("stty size inside bash: want 30 100; output %q", out)
	}
	if want := fmt.Sprintf("ppid=%d", os.Getpid()); !strings.Contains(out, want) {
		t.Errorf("bash should be a child of the server (%s); output %q", want, out)
	}

	io.WriteString(conn, "exit\n")
	if _, err := io.ReadAll(br); err != nil {
		t.Fatalf("after exit: want clean EOF, got %v", err)
	}
	waitStreams(t, a)

	logged, _ := os.ReadFile(a.log.f.Name())
	for _, want := range []string{`"echo answer=$((6*7))`, `"exit\n"`} {
		if !strings.Contains(string(logged), want) {
			t.Errorf("log missing %s; got:\n%s", want, logged)
		}
	}
}

// TestStreamClientLeavingEndsShell: when the client disconnects while bash is
// still running, the server must hang up the PTY and finish the session
// rather than leave the output copy blocked forever.
func TestStreamClientLeavingEndsShell(t *testing.T) {
	useTestShell(t)
	a := newTestApp(t)
	srv := httptest.NewServer(newHandler(a))
	defer srv.Close()
	conn, br := openStream(t, srv)

	io.WriteString(conn, "echo ready=$((1+1))\n")
	readUntil(t, br, "ready=2")
	conn.Close()
	waitStreams(t, a)
}

func TestStreamRejectsPlainGET(t *testing.T) {
	srv := httptest.NewServer(newHandler(newTestApp(t)))
	defer srv.Close()
	res, err := http.Get(srv.URL + "/stream")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusUpgradeRequired {
		t.Fatalf("status = %d, want 426", res.StatusCode)
	}
}
