package httpapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"ppstat/internal/auth"
	"ppstat/internal/config"
	"ppstat/internal/ingest"
	"ppstat/internal/model"
)

const (
	maxBatchEvents       = 100
	maxRequestBody       = 1 << 20
	maxEventProperties   = 16 * 1024
	maxOccurredSkewAhead = 5 * time.Minute
	maxOccurredSkewBack  = 7 * 24 * time.Hour
)

var eventTypePattern = regexp.MustCompile(`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`)

type Server struct {
	cfg      config.Config
	verifier *auth.Verifier
	pool     *ingest.Pool
	db       *sql.DB
	log      *slog.Logger
}

func New(cfg config.Config, verifier *auth.Verifier, pool *ingest.Pool, db *sql.DB, log *slog.Logger) *Server {
	if log == nil {
		log = slog.Default()
	}
	return &Server{cfg: cfg, verifier: verifier, pool: pool, db: db, log: log}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/telemetry/events", s.events)
	mux.HandleFunc("/healthz", s.health)
	mux.HandleFunc("/readyz", s.ready)
	mux.HandleFunc("/metrics", s.metrics)
	return s.recoverer(s.cors(mux))
}

type telemetryEventPayload struct {
	EventID       string          `json:"eventId"`
	EventType     string          `json:"eventType"`
	SchemaVersion int             `json:"schemaVersion"`
	OccurredAt    time.Time       `json:"occurredAt"`
	Path          string          `json:"path"`
	Properties    json.RawMessage `json:"properties"`
}

type telemetryBatch struct {
	AppID      string                  `json:"appId"`
	StreamName string                  `json:"streamName"`
	TxTime     string                  `json:"txTime"`
	TxSecret   string                  `json:"txSecret"`
	SessionID  string                  `json:"sessionId"`
	ClientID   string                  `json:"clientId"`
	Events     []telemetryEventPayload `json:"events"`
}

func (s *Server) events(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required")
		return
	}
	limit := s.cfg.MaxBodyBytes
	if limit <= 0 || limit > maxRequestBody {
		limit = maxRequestBody
	}
	receivedAt := time.Now().UTC()
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	var batch telemetryBatch
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(&batch); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid request")
		return
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid request")
		return
	}
	batch.AppID = strings.TrimSpace(batch.AppID)
	batch.StreamName = strings.TrimSpace(batch.StreamName)
	if batch.AppID == "" || batch.StreamName == "" ||
		utf8.RuneCountInString(batch.AppID) > 128 || utf8.RuneCountInString(batch.StreamName) > 128 ||
		len(batch.Events) == 0 || len(batch.Events) > maxBatchEvents {
		writeError(w, http.StatusBadRequest, "invalid_request", "appId and streamName must be 1..128 characters and 1..100 events are required")
		return
	}
	sessionID := clip(batch.SessionID, 64)
	if sessionID == "" {
		sessionID = clip(batch.ClientID, 64)
	}
	if sessionID == "" {
		sessionID = "anonymous"
	}
	clientID := clip(batch.ClientID, 64)
	ip := s.clientIP(r)
	userAgent := clip(r.UserAgent(), 255)

	events := make([]model.Event, 0, len(batch.Events))
	for _, event := range batch.Events {
		eventID := event.EventID
		eventType := event.EventType
		if strings.TrimSpace(eventID) == "" || utf8.RuneCountInString(eventID) > 64 ||
			len(eventType) > 64 || !eventTypePattern.MatchString(eventType) {
			writeError(w, http.StatusBadRequest, "invalid_request", "eventId and lower_snake_case eventType must be 1..64 characters")
			return
		}
		props := strings.TrimSpace(string(event.Properties))
		if props == "" {
			props = "{}"
		}
		if len(props) > maxEventProperties || !json.Valid([]byte(props)) || props[0] != '{' {
			writeError(w, http.StatusBadRequest, "invalid_request", "event properties must be a JSON object under 16KB")
			return
		}
		schemaVersion := event.SchemaVersion
		if schemaVersion > 1<<31-1 {
			writeError(w, http.StatusBadRequest, "invalid_request", "schemaVersion exceeds the supported integer range")
			return
		}
		if schemaVersion <= 0 {
			schemaVersion = 1
		}
		occurredAt := event.OccurredAt
		if occurredAt.IsZero() ||
			occurredAt.After(receivedAt.Add(maxOccurredSkewAhead)) ||
			occurredAt.Before(receivedAt.Add(-maxOccurredSkewBack)) {
			occurredAt = receivedAt
		}
		events = append(events, model.Event{
			EventID:       eventID,
			EventType:     eventType,
			SchemaVersion: schemaVersion,
			AppID:         batch.AppID,
			StreamName:    batch.StreamName,
			SessionID:     sessionID,
			ClientID:      clientID,
			Path:          clip(strings.ToLower(strings.TrimSpace(event.Path)), 16),
			OccurredAt:    occurredAt.UTC(),
			ReceivedAt:    receivedAt,
			UserAgent:     userAgent,
			IP:            ip,
			Properties:    props,
		})
	}

	if err := s.verifier.Verify(r.Context(), batch.AppID, batch.StreamName, batch.TxTime, batch.TxSecret); err != nil {
		if errors.Is(err, auth.ErrUnauthorized) {
			writeError(w, http.StatusUnauthorized, "invalid_credentials", "invalid credentials")
			return
		}
		if !errors.Is(err, auth.ErrUnavailable) {
			s.log.Error("credential verification failed", "appId", batch.AppID, "error", err)
		}
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "auth_unavailable", "credential store is unavailable")
		return
	}

	s.pool.Metrics().Received.Add(uint64(len(events)))
	accepted := s.pool.Submit(events)
	if accepted != len(events) {
		w.Header().Set("Retry-After", "1")
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status": "queue_full", "accepted": accepted, "error": "ingest queue is full; retry the batch",
		})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"status": "accepted", "accepted": accepted})
}

func (s *Server) clientIP(r *http.Request) string {
	host := r.RemoteAddr
	if s.cfg.TrustProxy {
		if forwarded := r.Header.Get("X-Forwarded-For"); forwarded != "" {
			host = strings.TrimSpace(strings.Split(forwarded, ",")[0])
		}
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		return clip(h, 45)
	}
	return clip(host, 45)
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	if s.db == nil {
		writeError(w, http.StatusServiceUnavailable, "not_ready", "database is not configured")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.db.PingContext(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "not_ready", "database is unavailable")
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ready"))
}

func (s *Server) metrics(w http.ResponseWriter, _ *http.Request) {
	m := s.pool.Metrics()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "ppstat_events_received_total %d\n", m.Received.Load())
	fmt.Fprintf(w, "ppstat_events_accepted_total %d\n", m.Accepted.Load())
	fmt.Fprintf(w, "ppstat_events_inserted_total %d\n", m.Inserted.Load())
	fmt.Fprintf(w, "ppstat_events_failed_total %d\n", m.Failed.Load())
	fmt.Fprintf(w, "ppstat_events_dropped_total %d\n", m.Dropped.Load())
	fmt.Fprintf(w, "ppstat_queue_length %d\n", s.pool.QueueLen())
	fmt.Fprintf(w, "ppstat_queue_capacity %d\n", s.pool.QueueCap())
}

func (s *Server) cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		allowed := ""
		for _, candidate := range s.cfg.CORSOrigins {
			if candidate == "*" || candidate == origin {
				allowed = candidate
				if candidate == "*" {
					allowed = origin
				}
				break
			}
		}
		if allowed != "" {
			w.Header().Set("Access-Control-Allow-Origin", allowed)
			w.Header().Add("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Methods", "POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
			w.Header().Set("Access-Control-Expose-Headers", "Retry-After")
			w.Header().Set("Access-Control-Max-Age", strconv.Itoa(86400))
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				s.log.Error("http panic", "error", recovered)
				writeError(w, http.StatusInternalServerError, "internal_error", "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"status": "error", "code": code, "error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func clip(value string, max int) string {
	for index := range value {
		if max == 0 {
			return value[:index]
		}
		max--
	}
	return value
}
