package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/namra4122/nm-multiplexer/internal/telemetry"
)

const (
	socketPath = "./server/server.sock"
	// logPath holds every raw chunk clients send over /stream. *.log is
	// gitignored.
	logPath = "./server/stream.log"
)

// app is the state the handlers share for the server's lifetime.
type app struct {
	started  time.Time
	log      *streamLog
	nextConn atomic.Int64   // numbers stream connections: conn-1, conn-2, …
	streams  sync.WaitGroup // hijacked streams still running
}

// responseJSON serializes data, records the serialized output on the handler
// span from ctx, and writes it.
func responseJSON(ctx context.Context, w http.ResponseWriter, status int, data any) {
	_, span := tracer.Start(ctx, "encode.json")
	defer span.End()

	body, err := json.Marshal(data)
	if err != nil {
		telemetry.RecordError(span, err)
		http.Error(w, "encode failed", http.StatusInternalServerError)
		return
	}
	telemetry.RecordPayload(span, "output", body)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if _, err := w.Write(body); err != nil {
		telemetry.RecordError(span, err)
	}
}

func healthCheck(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracer.Start(r.Context(), "handler.health")
	defer span.End()

	responseJSON(ctx, w, http.StatusOK, map[string]string{"status": "ok"})
}

// serverStats is what /memory reports. The client polls it every 300ms for
// its status bar.
type serverStats struct {
	HeapBytes     uint64  `json:"heap_bytes"`     // live Go heap objects
	SysBytes      uint64  `json:"sys_bytes"`      // everything the Go runtime got from the OS
	LogBytes      int64   `json:"log_bytes"`      // size of stream.log
	UptimeSeconds float64 `json:"uptime_seconds"` // since this server process started
}

func (a *app) readMemory(w http.ResponseWriter, r *http.Request) {
	ctx, span := tracer.Start(r.Context(), "handler.memory")
	defer span.End()

	// ReadMemStats briefly stops the world. At ~3 calls a second that is
	// negligible; at thousands it would show up in latency.
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	responseJSON(ctx, w, http.StatusOK, serverStats{
		HeapBytes:     m.HeapAlloc,
		SysBytes:      m.Sys,
		LogBytes:      a.log.Size(),
		UptimeSeconds: time.Since(a.started).Seconds(),
	})
}

// newHandler builds the layered stack: otelhttp (server span, extracts the
// client's traceparent) -> capture middleware -> route handlers.
func newHandler(a *app) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", healthCheck)
	mux.HandleFunc("/memory", a.readMemory)
	mux.HandleFunc("/stream", a.stream)
	return otelhttp.NewHandler(capture(mux), "nmux-server",
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			return "server " + r.Method + " " + r.URL.Path
		}),
	)
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := telemetry.Init(ctx, "nmux-server")
	if err != nil {
		return err
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTracing(flushCtx); err != nil {
			log.Printf("tracing shutdown: %v", err)
		}
	}()

	chunkLog, err := openStreamLog(logPath)
	if err != nil {
		return err
	}
	defer chunkLog.Close()
	a := &app{started: time.Now(), log: chunkLog}

	os.Remove(socketPath)
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		return err
	}

	srv := &http.Server{
		Handler: newHandler(a),
		// Every request context derives from ctx, so a signal reaches the
		// hijacked streams too (see the AfterFunc in stream.go).
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("listening on %s, logging streams to %s", socketPath, logPath)
	if err := srv.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	// Shutdown does not wait for hijacked connections; wait here so their
	// spans end before the tracing flush above runs.
	a.streams.Wait()
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
