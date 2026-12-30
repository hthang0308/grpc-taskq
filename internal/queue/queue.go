// Package queue is an in-memory task queue: a fixed pool of workers drains a
// job channel, and every state change is fanned out to Watch subscribers.
package queue

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/hthang0308/grpc-taskq/gen"
)

// Handler runs one task and returns its result, or an error to mark it FAILED.
type Handler func(ctx context.Context, t *pb.Task) (string, error)

// Queue runs submitted tasks on a worker pool and broadcasts state changes.
type Queue struct {
	handler Handler
	jobs    chan string

	mu     sync.RWMutex
	tasks  map[string]*pb.Task
	subs   map[int]*subscriber
	nextID atomic.Int64
	nextSub int

	wg     sync.WaitGroup
	stats  struct{ queued, running, done, failed atomic.Int64 }
}

type subscriber struct {
	kind string
	ch   chan *pb.Task
}

// New starts `workers` goroutines, each draining the job channel until ctx is
// cancelled. `buffer` bounds how many tasks can wait before Submit blocks.
func New(ctx context.Context, workers, buffer int, h Handler) *Queue {
	q := &Queue{
		handler: h,
		jobs:    make(chan string, buffer),
		tasks:   map[string]*pb.Task{},
		subs:    map[int]*subscriber{},
	}
	for i := 0; i < workers; i++ {
		q.wg.Add(1)
		go q.work(ctx)
	}
	return q
}

// Submit enqueues a task and returns it in the QUEUED state.
func (q *Queue) Submit(kind, payload string) *pb.Task {
	t := &pb.Task{
		Id:            fmt.Sprintf("t-%d", q.nextID.Add(1)),
		Kind:          kind,
		Payload:       payload,
		State:         pb.State_QUEUED,
		SubmittedUnix: time.Now().Unix(),
	}
	q.mu.Lock()
	q.tasks[t.Id] = t
	q.mu.Unlock()

	q.stats.queued.Add(1)
	q.publish(t)
	q.jobs <- t.Id
	return clone(t)
}

// Get returns a copy of one task, or false if unknown.
func (q *Queue) Get(id string) (*pb.Task, bool) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	t, ok := q.tasks[id]
	if !ok {
		return nil, false
	}
	return clone(t), true
}

// Subscribe returns a channel of state changes and a cancel func. A filter of
// "" receives every kind. The caller must drain the channel; a slow subscriber
// drops updates rather than stalling a worker.
func (q *Queue) Subscribe(kind string) (<-chan *pb.Task, func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	id := q.nextSub
	q.nextSub++
	s := &subscriber{kind: kind, ch: make(chan *pb.Task, 64)}
	q.subs[id] = s
	return s.ch, func() {
		q.mu.Lock()
		if sub, ok := q.subs[id]; ok {
			delete(q.subs, id)
			close(sub.ch)
		}
		q.mu.Unlock()
	}
}

// Stats returns a snapshot of the counters.
func (q *Queue) Stats() (queued, running, done, failed int64) {
	return q.stats.queued.Load(), q.stats.running.Load(), q.stats.done.Load(), q.stats.failed.Load()
}

// Wait blocks until every worker has returned (used for graceful shutdown).
func (q *Queue) Wait() { q.wg.Wait() }

func (q *Queue) work(ctx context.Context) {
	defer q.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case id := <-q.jobs:
			q.run(ctx, id)
		}
	}
}

func (q *Queue) run(ctx context.Context, id string) {
	q.mu.RLock()
	t := q.tasks[id]
	q.mu.RUnlock()
	if t == nil {
		return
	}

	q.set(t, pb.State_RUNNING, "")
	q.stats.queued.Add(-1)
	q.stats.running.Add(1)

	res, err := q.handler(ctx, clone(t))

	q.stats.running.Add(-1)
	if err != nil {
		q.set(t, pb.State_FAILED, err.Error())
		q.stats.failed.Add(1)
		return
	}
	q.set(t, pb.State_DONE, res)
	q.stats.done.Add(1)
}

func (q *Queue) set(t *pb.Task, s pb.State, result string) {
	q.mu.Lock()
	t.State = s
	if result != "" {
		t.Result = result
	}
	snap := clone(t)
	q.mu.Unlock()
	q.publish(snap)
}

func (q *Queue) publish(t *pb.Task) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	for _, s := range q.subs {
		if s.kind != "" && !strings.EqualFold(s.kind, t.Kind) {
			continue
		}
		select {
		case s.ch <- clone(t):
		default: // slow subscriber: drop rather than block a worker
		}
	}
}

func clone(t *pb.Task) *pb.Task {
	c := *t
	return &c
}
