package httpapi

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"ppstat/internal/auth"
	"ppstat/internal/config"
	"ppstat/internal/ingest"
	"ppstat/internal/model"
)

type captureWriter struct {
	events chan model.Event
}

func (w *captureWriter) InsertBatch(_ context.Context, events []model.Event) (int64, error) {
	for _, event := range events {
		w.events <- event
	}
	return int64(len(events)), nil
}

func testConfig() config.Config {
	return config.Config{
		MaxBodyBytes: 1 << 20,
		CORSOrigins:  []string{"*"},
	}
}

func testToken(secret, appID, streamName, txTime string) string {
	sum := md5.Sum([]byte(secret + appID + "/" + streamName + strings.ToUpper(txTime)))
	return hex.EncodeToString(sum[:])
}

func futureTxTime() string {
	return strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 16)
}

func TestSubmitAcceptsAndEnqueuesBatch(t *testing.T) {
	writer := &captureWriter{events: make(chan model.Event, 4)}
	pool := ingest.New(writer, 1, 32, 4, 10*time.Millisecond, nil, slog.Default())
	pool.Start()
	defer pool.Close(context.Background())

	cfg := testConfig()
	verifier := auth.NewVerifier(auth.StaticSource{AppID: "app1", Secret: "secret1"}, time.Minute)
	server := New(cfg, verifier, pool, nil, slog.Default())
	handler := server.Handler()

	txTime := futureTxTime()
	body := `{"appId":"app1","streamName":"live1","txTime":"` + txTime + `","txSecret":"` +
		testToken("secret1", "app1", "live1", txTime) + `","sessionId":"sess-1","clientId":"client-1",` +
		`"events":[{"eventId":"e1","eventType":"first_frame","schemaVersion":1,` +
		`"occurredAt":"2026-12-03T10:00:00Z","path":"edge","properties":{"costTimeMs":123}}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/events", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}

	select {
	case event := <-writer.events:
		if event.EventID != "e1" || event.EventType != "first_frame" {
			t.Fatalf("unexpected event: %+v", event)
		}
		if event.AppID != "app1" || event.StreamName != "live1" || event.SessionID != "sess-1" {
			t.Fatalf("attribution: %+v", event)
		}
		if event.Properties != `{"costTimeMs":123}` {
			t.Fatalf("properties=%q", event.Properties)
		}
	case <-time.After(time.Second):
		t.Fatal("event was not written")
	}
}

func TestSubmitRejectsBadToken(t *testing.T) {
	writer := &captureWriter{events: make(chan model.Event, 1)}
	pool := ingest.New(writer, 1, 8, 4, 10*time.Millisecond, nil, slog.Default())
	pool.Start()
	defer pool.Close(context.Background())

	server := New(testConfig(), auth.NewVerifier(auth.StaticSource{AppID: "app1", Secret: "secret1"}, time.Minute), pool, nil, slog.Default())
	body := `{"appId":"app1","streamName":"live1","txTime":"` + futureTxTime() + `","txSecret":"bad",` +
		`"events":[{"eventId":"e1","eventType":"first_frame"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/events", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestSubmitRejectsNonObjectProperties(t *testing.T) {
	writer := &captureWriter{events: make(chan model.Event, 1)}
	pool := ingest.New(writer, 1, 8, 4, 10*time.Millisecond, nil, slog.Default())
	pool.Start()
	defer pool.Close(context.Background())

	verifier := auth.NewVerifier(auth.StaticSource{AppID: "app1", Secret: "secret1"}, time.Minute)
	server := New(testConfig(), verifier, pool, nil, slog.Default())
	txTime := futureTxTime()
	body := `{"appId":"app1","streamName":"live1","txTime":"` + txTime + `","txSecret":"` +
		testToken("secret1", "app1", "live1", txTime) + `",` +
		`"events":[{"eventId":"e1","eventType":"first_frame","properties":[]}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/events", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestTelemetryBatchContract(t *testing.T) {
	txTime := futureTxTime()
	wrap := func(events string) string {
		return `{"appId":"app1","streamName":"live1","txTime":"` + txTime + `","txSecret":"` +
			testToken("secret1", "app1", "live1", txTime) + `","clientId":"stable-client","events":[` + events + `]}`
	}
	const event = `{"eventId":"e1","eventType":"future_event","occurredAt":"2000-01-01T00:00:00Z","properties":{"additional":true}}`
	writer := &captureWriter{events: make(chan model.Event, 2)}
	pool := ingest.New(writer, 1, 2, 2, 5*time.Millisecond, nil, nil)
	handler := New(testConfig(), auth.NewVerifier(auth.StaticSource{AppID: "app1", Secret: "secret1"}, time.Minute), pool, nil, nil).Handler()
	defer pool.Close(context.Background())
	submit := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/events", strings.NewReader(body))
		req.Header.Set("Origin", "https://player.example")
		req.Header.Set("Content-Type", "text/plain")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	for name, body := range map[string]string{
		"trailing data":   wrap(event) + `{}`,
		"oversize body":   wrap(event) + strings.Repeat(" ", 1<<20),
		"too many events": wrap(strings.Repeat(event+",", 100) + event),
		"oversize props":  wrap(`{"eventId":"e1","eventType":"future_event","properties":{"text":"` + strings.Repeat("x", 16<<10) + `"}}`),
		"invalid name":    wrap(`{"eventId":"e1","eventType":"UpperCase"}`),
		"invalid ID":      wrap(`{"eventId":"` + strings.Repeat("x", 65) + `","eventType":"future_event"}`),
		"invalid version": wrap(`{"eventId":"e1","eventType":"future_event","schemaVersion":2147483648}`),
	} {
		t.Run(name, func(t *testing.T) {
			if rec := submit(body); rec.Code != http.StatusBadRequest {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
		})
	}
	if rec := submit(wrap(event + "," + event)); rec.Code != http.StatusAccepted {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec := submit(wrap(event))
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "queue_full") ||
		rec.Header().Get("Retry-After") == "" || rec.Header().Get("Access-Control-Expose-Headers") != "Retry-After" {
		t.Fatalf("queue full: status=%d body=%s headers=%v", rec.Code, rec.Body.String(), rec.Header())
	}
	pool.Start()
	select {
	case event := <-writer.events:
		if event.SessionID != "stable-client" || event.EventType != "future_event" || event.SchemaVersion != 1 ||
			!event.OccurredAt.Equal(event.ReceivedAt) || event.Properties != `{"additional":true}` {
			t.Fatalf("unexpected event: %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("queued event was not written")
	}
}
