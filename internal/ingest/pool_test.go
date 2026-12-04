package ingest

import (
	"context"
	"errors"
	"testing"
	"time"

	"ppstat/internal/model"
)

type retryWriter struct {
	calls int
}

func (w *retryWriter) InsertBatch(_ context.Context, _ []model.Event) (int64, error) {
	w.calls++
	return 0, errors.New("database unavailable")
}

func TestPoolDropsBatchAfterThreeRetries(t *testing.T) {
	writer := &retryWriter{}
	pool := New(writer, 1, 2, 2, time.Second, nil, nil)
	pool.Start()
	if accepted := pool.Submit([]model.Event{{EventID: "a"}, {EventID: "b"}}); accepted != 2 {
		t.Fatalf("accepted %d events", accepted)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	pool.Close(ctx)
	if writer.calls != 4 || pool.Metrics().Dropped.Load() != 2 {
		t.Fatalf("attempts=%d, dropped=%d", writer.calls, pool.Metrics().Dropped.Load())
	}
	if accepted := pool.Submit([]model.Event{{EventID: "c"}}); accepted != 0 {
		t.Fatalf("accepted %d events after closing", accepted)
	}
}
