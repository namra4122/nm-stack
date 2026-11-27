// Command client is the nmux client. It has two modes:
//
//   - stream mode (default): opens one long-lived connection to the server
//     (roadmap milestone 1, see stream.go). What you type goes to the server,
//     which logs it and acks it; a status bar shows the server's /memory.
//   - probe mode (-probe): sends traced HTTP requests to the server over its
//     Unix socket, so we can check the client→server path end to end.
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"github.com/namra4122/nm-multiplexer/internal/telemetry"
)

// socketPath is the Unix socket the server listens on. A Unix socket is a
// file on disk rather than a TCP port, so only local processes can connect.
const socketPath = "./server/server.sock"

var tracer = telemetry.Tracer("nmux/client")

// probe sends traced requests to the server over the Unix socket. otelhttp's
// transport creates the client span and injects the traceparent header, so
// the server's spans join this trace.
func probe(ctx context.Context, paths []string) (err error) {
	ctx, span := tracer.Start(ctx, "client.probe")
	defer func() {
		telemetry.RecordError(span, err)
		span.End()
	}()

	client := newHTTPClient(5 * time.Second)

	// Stop at the first failing path; the error is returned to main.
	for _, path := range paths {
		if err := request(ctx, client, path); err != nil {
			return err
		}
	}
	return nil
}

// newHTTPClient returns a traced HTTP client that talks to the server's Unix
// socket. net/http only knows how to dial TCP. A custom DialContext ignores
// the host:port from the URL and always connects to the Unix socket, so we
// can still use normal HTTP requests against "http://unix/...". otelhttp's
// transport creates a client span per request and injects traceparent.
func newHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: otelhttp.NewTransport(&http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", socketPath)
			},
		}),
	}
}

// request sends one GET for path, prints "path status body", and returns an
// error for transport failures or any 4xx/5xx status.
func request(ctx context.Context, client *http.Client, path string) (err error) {
	ctx, span := tracer.Start(ctx, "client.request "+path)
	defer func() {
		telemetry.RecordError(span, err)
		span.End()
	}()

	// The host "unix" is a placeholder: the custom dialer in probe ignores it.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://unix"+path, nil)
	if err != nil {
		return err
	}
	span.SetAttributes(attribute.String("request.method", req.Method), attribute.String("request.url", req.URL.String()))
	telemetry.RecordPayload(span, "request.body", nil)

	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	body, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	span.SetAttributes(attribute.Int("response.status", res.StatusCode))
	telemetry.RecordPayload(span, "response.body", body)
	fmt.Printf("%s %d %s\n", path, res.StatusCode, bytes.TrimSpace(body))

	if res.StatusCode >= 400 {
		return fmt.Errorf("%s: unexpected status %d", path, res.StatusCode)
	}
	return nil
}

func main() {
	probeMode := flag.Bool("probe", false, "send traced requests to the server instead of streaming")
	flag.Parse()

	// Set up tracing first so every mode exports spans to Jaeger.
	ctx := context.Background()
	shutdownTracing, err := telemetry.Init(ctx, "nmux-client")
	if err != nil {
		log.Fatal(err)
	}

	if *probeMode {
		// Any extra arguments are paths to request; default to two checks.
		paths := flag.Args()
		if len(paths) == 0 {
			paths = []string{"/health", "/memory"}
		}
		err = probe(ctx, paths)
	} else {
		// Exporter errors would print over the status bar; drop them.
		// ^C cancels ctx instead of killing the process, so the terminal is
		// restored and spans are flushed.
		otel.SetErrorHandler(otel.ErrorHandlerFunc(func(error) {}))
		sigCtx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		err = runStream(sigCtx)
		stop()
	}

	// Flush buffered spans before exiting. This uses a fresh context with its
	// own timeout so a slow or missing Jaeger cannot hang the exit.
	flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if serr := shutdownTracing(flushCtx); serr != nil {
		log.Printf("tracing shutdown: %v", serr)
	}
	// log.Fatal calls os.Exit, which skips deferred calls. That is why the
	// tracing flush happens above, before this point.
	if err != nil {
		log.Fatal(err)
	}
}
