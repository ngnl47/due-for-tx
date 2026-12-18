package node

import (
	"context"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
)

type actorQueueBaseContext = Context

// 完成信号在底层对象归还后发出，复用包装对象不与消费者并发。
type actorQueueCompletionContext struct {
	actorQueueBaseContext
	done chan struct{}
}

func (c *actorQueueCompletionContext) recycle() {
	c.actorQueueBaseContext.recycle()
	c.done <- struct{}{}
}

func actorRoundTrip(t testing.TB, kind Kind) func() {
	var (
		n = newTestNode(t)
		k = testKind(t, n, "queue", 64, ignoreMessage)
		c = &actorQueueCompletionContext{done: make(chan struct{}, 1)}
	)
	if err := k.AddEventHandler(cluster.Connect, func(Context) {}); err != nil {
		t.Fatal(err)
	}
	setWorking(n)
	a := testActor(t, k, 1)
	write := func() {
		if kind == Event {
			e := n.evtPool.Get().(*event)
			e.event, e.ctx = cluster.Connect, context.Background()
			c.actorQueueBaseContext = e
		} else {
			r := n.reqPool.Get().(*request)
			r.route, r.ctx, r.method = 1, context.Background(), k.methods[1]
			c.actorQueueBaseContext = r
		}
		if err := a.send(c, false); err != nil {
			t.Fatal(err)
		}
		<-c.done
	}
	for range 128 {
		write()
	}
	return write
}

func TestActorQueueSequentialWritesDoNotAllocateTimers(t *testing.T) {
	for _, kind := range []Kind{Request, Event} {
		write := actorRoundTrip(t, kind)
		if allocs := testing.AllocsPerRun(256, write); allocs >= 1 {
			t.Fatalf("每次投递分配 %.2f 个对象", allocs)
		}
	}
}

func BenchmarkActorQueueRoundTrip(b *testing.B) {
	for name, kind := range map[string]Kind{"request": Request, "event": Event} {
		b.Run(name, func(b *testing.B) {
			write := actorRoundTrip(b, kind)
			b.ReportAllocs()
			for b.Loop() {
				write()
			}
		})
	}
}

// 等待者进入慢路径时才读取 Done，测试不靠 sleep 猜测写者是否已经阻塞。
type waitingContext struct {
	context.Context
	waiting chan struct{}
}

func (w waitingContext) Done() <-chan struct{} {
	select {
	case w.waiting <- struct{}{}:
	default:
	}
	return w.Context.Done()
}

func TestActorQueueFullWriteTimeout(t *testing.T) {
	for _, stop := range []bool{false, true} {
		t.Run(map[bool]string{false: "取消", true: "停止"}[stop], func(t *testing.T) {
			var (
				n       = newTestNode(t)
				start   = make(chan struct{})
				resume  = make(chan struct{})
				waiting = make(chan struct{}, 1)
				sent    = make(chan error, 1)
				results = make(chan ActorResult, 3)
				k       = testKind(t, n, "role", 1, func(c Context, input any) ([]byte, error) {
					if input == "first" {
						close(start)
						<-resume
					}
					return nil, nil
				})
			)
			setWorking(n)
			a := testActor(t, k, 1)
			send := func(ctx context.Context, input string) error {
				return a.Submit(ctx, 1, 1, input, func(r ActorResult) { results <- r })
			}
			if err := send(t.Context(), "first"); err != nil {
				t.Fatal(err)
			}
			waitActorReplyRegression(t, start)
			if err := send(t.Context(), "second"); err != nil {
				t.Fatal(err)
			}
			if err := send(context.Background(), "no-deadline"); !errors.Is(err, errors.ErrActorMailboxFull) {
				t.Fatal(err)
			}
			timeout, finish := context.WithTimeout(t.Context(), time.Millisecond)
			err := send(timeout, "timeout")
			finish()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			go func() { sent <- send(waitingContext{ctx, waiting}, "waiting") }()
			waitActorReplyRegression(t, waiting)
			want := context.Canceled
			if stop {
				a.RequestStop()
				want = errors.ErrActorNotStarted
			} else {
				cancel()
			}
			if err := waitActorReplyRegression(t, sent); !errors.Is(err, want) {
				t.Fatal(err)
			}
			close(resume)
			if r := waitActorReplyRegression(t, results); r.State != ActorReturned {
				t.Fatal(r)
			}
			r := waitActorReplyRegression(t, results)
			if stop && r.State != ActorSkipped || !stop && r.State != ActorReturned {
				t.Fatal(r)
			}
			if !stop {
				if err := send(t.Context(), "again"); err != nil {
					t.Fatal(err)
				}
				if r := waitActorReplyRegression(t, results); r.State != ActorReturned {
					t.Fatal(r)
				}
			}
			a.RequestStop()
			waitActorReplyRegression(t, a.Done())
			if len(results) != 0 {
				t.Fatal("拒绝后重复完成")
			}
		})
	}
}
