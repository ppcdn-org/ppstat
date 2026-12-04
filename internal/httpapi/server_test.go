package httpapi

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/hex"
	"log/slog"
	"net/http"
	"net/http/httptest"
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

func (w *captureWriter) InsertBatch(_ context.Context, events []model.Event) error {
	for _, event := range events {
		w.events <- event
	}
	return nil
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

func TestSubmitAcceptsAndEnqueuesBatch(t *testing.T) {
	writer := &captureWriter{events: make(chan model.Event, 4)}
	pool := ingest.New(writer, 1, 32, 4, 10*time.Millisecond, nil, slog.Default())
	pool.Start()
	defer pool.Close(context.Background())

	cfg := testConfig()
	verifier := auth.NewVerifier(auth.StaticSource{AppID: "app1", Secret: "secret1"}, time.Minute)
	server := New(cfg, verifier, pool, nil, slog.Default())
	handler := server.Handler()

	const txTime = "6B49D200"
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
	body := `{"appId":"app1","streamName":"live1","txTime":"6B49D200","txSecret":"bad",` +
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
	const txTime = "6B49D200"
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
