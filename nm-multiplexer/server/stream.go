// stream.go is milestone 1 of teach/ROADMAP.md: a long-lived byte stream on
// the same Unix socket that serves the HTTP endpoints.
//
// The client opens it with an HTTP Upgrade, as WebSockets do:
//
//	client → GET /stream  Connection: Upgrade, Upgrade: nmux-stream, traceparent: …
//	server ← HTTP/1.1 101 Switching Protocols
//	server ← "greetings master, welcome to the dungeon\n"
//	client → raw bytes …        (each chunk: traced, appended to stream.log)
//	server ← "data is stored\n" (one per chunk)
//
// After the 101 the server hijacks the connection: net/http lets go of the
// socket, and from then on it is a plain two-way byte pipe owned by this
// handler until one side closes it.
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/namra4122/nm-multiplexer/internal/telemetry"
)

const (
	streamProtocol = "nmux-stream"
	greeting       = "greetings master, welcome to the dungeon\n"
	ackMessage     = "data is stored\n"
)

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

	// Read through rw.Reader, not conn: bytes the client sent right behind
	// its request may already sit in net/http's read buffer.
	err = a.serveStream(ctx, id, rw.Reader, conn)
	telemetry.RecordError(span, err)
	span.AddEvent("stream.closed")
}

// handleChunk is one trip round the copy loop: trace the bytes, append them
// to the log, and tell the client they are stored. Each chunk gets its own
// child span, so Jaeger shows the session as a timeline of what was sent.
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

	if _, err := io.WriteString(w, ackMessage); err != nil {
		return fmt.Errorf("sending ack: %w", err)
	}
	return nil
}

// serveStream is the server's copy loop. It reads whatever the client sends,
// in whatever sized pieces the kernel hands over, passes each piece to
// handleChunk (which writes the ack to w), and keeps going until the client
// is gone. It returns nil when the client closes its end normally, and an
// error for anything else.
func (a *app) serveStream(ctx context.Context, id string, r io.Reader, w io.Writer) error {
	buf := make([]byte, 4096)
	// TODO(human): the copy loop.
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
