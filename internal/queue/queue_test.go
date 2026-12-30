package queue

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/hthang0308/grpc-taskq/gen"
)

// echo handler: succeeds unless the payload is "fail".
func echo(_ context.Context, t *pb.Task) (string, error) {
	if t.Payload == "fail" {
		return "", errors.New("asked to fail")
	}
	return "ok:" + t.Payload, nil
}

func TestSubmitRunsToDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q := New(ctx, 2, 8, echo)

	updates, unsub := q.Subscribe("")
	defer unsub()

	task := q.Submit("email", "hi")
	if task.State != pb.State_QUEUED {
		t.Fatalf("want QUEUED on submit, got %s", task.State)
	}

	final := waitFor(t, updates, task.Id, pb.State_DONE)
	if final.Result != "ok:hi" {
		t.Fatalf("want result ok:hi, got %q", final.Result)
	}
}

func TestFailedTask(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q := New(ctx, 1, 4, echo)
	updates, unsub := q.Subscribe("")
	defer unsub()

	task := q.Submit("job", "fail")
	final := waitFor(t, updates, task.Id, pb.State_FAILED)
	if final.Result == "" {
		t.Fatal("want an error result on failure")
	}
	if _, _, _, failed := q.Stats(); failed != 1 {
		t.Fatalf("want failed=1, got %d", failed)
	}
}

func TestWatchKindFilter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q := New(ctx, 2, 8, echo)
	emails, unsub := q.Subscribe("email")
	defer unsub()

	q.Submit("sms", "x") // should not reach the email subscriber
	want := q.Submit("email", "y")

	got := waitFor(t, emails, want.Id, pb.State_DONE)
	if got.Kind != "email" {
		t.Fatalf("kind filter leaked: got %s", got.Kind)
	}
}

func waitFor(t *testing.T, ch <-chan *pb.Task, id string, state pb.State) *pb.Task {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case u := <-ch:
			if u.Id == id && u.State == state {
				return u
			}
		case <-deadline:
			t.Fatalf("timed out waiting for %s to reach %s", id, state)
		}
	}
}
