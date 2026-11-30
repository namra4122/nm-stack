// Command dashboard serves a small web page for this project's traces, so you
// don't have to search for them in the Jaeger UI.
//
//	go run ./dashboard            # from the module root
//	open http://localhost:7070
//
// The page (web/) is embedded in the binary. It reads traces through this
// process, which forwards a few read-only calls to Jaeger's query API: Jaeger
// sends no CORS headers, so a page on another port can't call it directly.
//
// Traces hold everything typed into a session, so the dashboard listens on
// loopback by default and answers only requests addressed to localhost.
package main

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"
)

//go:embed web
var webFiles embed.FS

// unsampledTraceparent returns a W3C traceparent whose sampled flag is off.
// Jaeger traces its own API calls unless the caller opts out; without this,
// every refresh would add traces to the store we are reading.
func unsampledTraceparent() string {
	var b [24]byte
	rand.Read(b[:]) // never fails since Go 1.24
	return fmt.Sprintf("00-%x-%x-00", b[:16], b[16:])
}

// localOnly rejects requests whose Host is not this machine. Listening on
// loopback is not enough: with DNS rebinding, a website can point its own
// domain at 127.0.0.1 and have your browser read the traces for it.
func localOnly(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		switch host {
		case "localhost", "127.0.0.1", "::1", "[::1]":
		default:
			http.Error(w, "dashboard is only available on localhost", http.StatusForbidden)
			return
		}
		// Scripts come only from our own files, so even if trace data were
		// ever inserted as HTML, it could not run.
		w.Header().Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// newHandler serves the page and the three Jaeger calls it needs.
func newHandler(jaeger *url.URL) (http.Handler, error) {
	web, err := fs.Sub(webFiles, "web")
	if err != nil {
		return nil, err
	}

	proxy := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(jaeger)
			pr.Out.Header.Del("Cookie") // localhost cookies belong to other apps
			pr.Out.Header.Set("Traceparent", unsampledTraceparent())
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() != nil {
				return // the browser went away; nobody is left to answer
			}
			writeJSON(w, http.StatusBadGateway, map[string]string{
				"error": fmt.Sprintf("Can't reach Jaeger at %s (%v). Is its container running?", jaeger, err),
			})
		},
	}

	mux := http.NewServeMux()
	mux.Handle("GET /api/v3/services", proxy)
	mux.Handle("GET /api/v3/operations", proxy)
	mux.Handle("GET /api/v3/traces", proxy)
	mux.HandleFunc("GET /config.json", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"jaegerURL": jaeger.String()})
	})
	mux.Handle("GET /", http.FileServerFS(web))
	return localOnly(mux), nil
}

func run() error {
	addr := flag.String("addr", "127.0.0.1:7070", "address to listen on")
	jaegerURL := flag.String("jaeger", "http://localhost:16686", "Jaeger UI/query base URL")
	flag.Parse()

	jaeger, err := url.Parse(*jaegerURL)
	if err != nil {
		return fmt.Errorf("-jaeger: %w", err)
	}
	if (jaeger.Scheme != "http" && jaeger.Scheme != "https") || jaeger.Host == "" {
		return fmt.Errorf("-jaeger: want a URL like http://localhost:16686, got %q", *jaegerURL)
	}
	handler, err := newHandler(jaeger)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("dashboard on http://%s, reading traces from %s", listener.Addr(), jaeger)
	if err := srv.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
