package main

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func handlerFor(t *testing.T, jaeger string) http.Handler {
	t.Helper()
	u, err := url.Parse(jaeger)
	if err != nil {
		t.Fatal(err)
	}
	h, err := newHandler(u)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func do(h http.Handler, method, host, target string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, target, nil)
	r.Host = host
	r.Header.Set("Cookie", "other-app=secret")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestProxyForwardsUnsampledReads(t *testing.T) {
	var got *http.Request
	jaeger := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		w.Write([]byte(`{}`))
	}))
	defer jaeger.Close()

	w := do(handlerFor(t, jaeger.URL), "GET", "localhost:7070", "/api/v3/traces?query.service_name=nmux-client")
	if w.Code != http.StatusOK || got == nil {
		t.Fatalf("status %d, forwarded: %v", w.Code, got != nil)
	}
	if got.URL.Path != "/api/v3/traces" || got.URL.Query().Get("query.service_name") != "nmux-client" {
		t.Errorf("forwarded URL = %s", got.URL)
	}
	if tp := got.Header.Get("Traceparent"); len(tp) != 55 || !strings.HasSuffix(tp, "-00") {
		t.Errorf("traceparent = %q, want an unsampled one", tp)
	}
	if c := got.Header.Get("Cookie"); c != "" {
		t.Errorf("cookie forwarded to Jaeger: %q", c)
	}
}

func TestAccessLimits(t *testing.T) {
	jaeger := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("request should not have reached Jaeger")
	}))
	defer jaeger.Close()
	h := handlerFor(t, jaeger.URL)

	for _, tc := range []struct {
		method, host, path string
		want               int
	}{
		{"GET", "evil.example:7070", "/api/v3/services", http.StatusForbidden},
		{"GET", "evil.example", "/", http.StatusForbidden},
		{"POST", "localhost:7070", "/api/v3/traces", http.StatusMethodNotAllowed},
		{"GET", "localhost:7070", "/api/ai/mcp/", http.StatusNotFound},
		{"GET", "[::1]:7070", "/", http.StatusOK},
		{"GET", "127.0.0.1:7070", "/app.js", http.StatusOK},
	} {
		if w := do(h, tc.method, tc.host, tc.path); w.Code != tc.want {
			t.Errorf("%s %s%s = %d, want %d", tc.method, tc.host, tc.path, w.Code, tc.want)
		}
	}
}

func TestJaegerDown(t *testing.T) {
	jaeger := httptest.NewServer(http.NotFoundHandler())
	jaeger.Close() // nothing listens on this port any more

	w := do(handlerFor(t, jaeger.URL), "GET", "localhost:7070", "/api/v3/services")
	if w.Code != http.StatusBadGateway || !strings.Contains(w.Body.String(), "Can't reach Jaeger") {
		t.Errorf("got %d %s", w.Code, w.Body)
	}
}
