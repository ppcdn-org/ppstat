package ingest

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"ppstat/internal/model"
)

type Writer interface {
	InsertBatch(ctx context.Context, events []model.Event) error
}

type Metrics struct {
	Received atomic.Uint64
	Accepted atomic.Uint64
	Inserted atomic.Uint64
	Failed   atomic.Uint64
	Dropped  atomic.Uint64
}

type Pool struct {
	queue    chan model.Event
	writer   Writer
	workers  int
	batch    int
	interval time.Duration
	metrics  *Metrics
	log      *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	once   sync.Once
}

func New(writer Writer, workers, queueSize, batch int, interval time.Duration, metrics *Metrics, log *slog.Logger) *Pool {
	ctx, cancel := context.WithCancel(context.Background())
	if metrics == nil {
		metrics = &Metrics{}
	}
	if log == nil {
		log = slog.Default()
	}
	return &Pool{
		queue:    make(chan model.Event, queueSize),
		writer:   writer,
		workers:  workers,
		batch:    batch,
		interval: interval,
		metrics:  metrics,
		log:      log,
		ctx:      ctx,
		cancel:   cancel,
	}
}

func (p *Pool) Start() {
	for i := 0; i < p.workers; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}
}

// Submit is non-blocking. It returns how many events fit in the queue; the
// caller turns a short count into a 503 so pplayer retries the batch. Retried
// events are harmless because event_id is the storage dedupe key.
func (p *Pool) Submit(events []model.Event) int {
	accepted := 0
	for _, event := range events {
		select {
		case p.queue <- event:
			accepted++
		default:
			p.metrics.Accepted.Add(uint64(accepted))
			return accepted
		}
	}
	p.metrics.Accepted.Add(uint64(accepted))
	return accepted
}

func (p *Pool) QueueLen() int     { return len(p.queue) }
func (p *Pool) QueueCap() int     { return cap(p.queue) }
func (p *Pool) Metrics() *Metrics { return p.metrics }

func (p *Pool) worker(id int) {
	defer p.wg.Done()
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	batch := make([]model.Event, 0, p.batch)
	for {
		select {
		case event, ok := <-p.queue:
			if !ok {
				p.flush(id, batch)
				return
			}
			batch = append(batch, event)
			if len(batch) >= p.batch {
				p.flush(id, batch)
				batch = batch[:0]
			}
		case <-ticker.C:
			if len(batch) > 0 {
				p.flush(id, batch)
				batch = batch[:0]
			}
		case <-p.ctx.Done():
			p.flush(id, batch)
			return
		}
	}
}

func (p *Pool) flush(workerID int, batch []model.Event) {
	if len(batch) == 0 {
		return
	}
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = p.writer.InsertBatch(ctx, batch)
		cancel()
		if err == nil {
			p.metrics.Inserted.Add(uint64(len(batch)))
			return
		}
		select {
		case <-time.After(time.Duration(attempt+1) * 100 * time.Millisecond):
		case <-p.ctx.Done():
			break
		}
	}
	p.metrics.Failed.Add(uint64(len(batch)))
	p.metrics.Dropped.Add(uint64(len(batch)))
	p.log.Error("telemetry batch insert failed",
		"worker", workerID, "events", len(batch), "error", err)
}

// Close stops accepting events, drains already queued ones, and waits for the
// workers. If ctx expires first it cancels the workers; at-most one batch may
// then be dropped.
func (p *Pool) Close(ctx context.Context) {
	p.once.Do(func() { close(p.queue) })
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		p.cancel()
		<-done
	}
	p.cancel()
}
