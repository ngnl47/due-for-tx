package node

import (
	"context"
	"testing"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
)

// 共享处理器允许跨实例并发。同一实例内本地消息和独立调用必须按入队顺序执行。
func TestActorDeliverAndSubmitOrder(t *testing.T) {
	type key struct{}
	var (
		n        = newTestNode(t, WithContextFunc(func() context.Context { return context.WithValue(t.Context(), key{}, "node") }))
		entered  = make(chan struct{})
		resume   = make(chan struct{})
		results  = make(chan int32, 3)
		complete = make(chan ActorResult, 1)
		k        = testKind(t, n, "role", 2, func(c Context, input any) ([]byte, error) {
			if c.Actor().Kind() != "role" || c.Actor().ID() != 9 || c.UID() != 42 {
				t.Error("目标和来源不一致")
			}
			if input != nil {
				if c.Context().Value(key{}) != "call" {
					t.Error("调用上下文未透传")
				}
				results <- 0
				return input.([]byte), nil
			}
			if c.Context().Value(key{}) != "node" {
				t.Error("本地消息没有使用 Node 上下文")
			}
			if c.Seq() == 1 {
				close(entered)
				<-resume
			}
			results <- c.Seq()
			return nil, nil
		})
	)
	setWorking(n)
	a := testActor(t, k, 9)
	for _, seq := range []int32{1, 2} {
		if err := a.Deliver(42, &cluster.Message{Route: 1, Seq: seq}); err != nil {
			t.Fatal(err)
		}
		if seq == 1 {
			waitActorReplyRegression(t, entered)
		}
	}
	if err := a.Submit(context.WithValue(t.Context(), key{}, "call"), 42, 1, []byte("body"), func(r ActorResult) { complete <- r }); err != nil {
		t.Fatal(err)
	}
	if len(results) != 0 {
		t.Fatal("同一实体发生并发执行")
	}
	close(resume)
	for _, seq := range []int32{1, 2, 0} {
		if got := waitActorReplyRegression(t, results); got != seq {
			t.Fatalf("期望 %d 实际 %d", seq, got)
		}
	}
	if r := waitActorReplyRegression(t, complete); r.State != ActorReturned || string(r.Body) != "body" {
		t.Fatal(r)
	}
}

func TestActorActivationCancellation(t *testing.T) {
	n := newTestNode(t)
	k := testKind(t, n, "role", 1, ignoreMessage)
	setWorking(n)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := k.Activate(ctx, 1); !errors.Is(err, context.Canceled) || n.counter.Load() != 0 {
		t.Fatal(err)
	}
	testActor(t, k, 1)
	if _, _, err := k.Activate(ctx, 1); !errors.Is(err, context.Canceled) || n.counter.Load() != 1 {
		t.Fatal(err)
	}
}
