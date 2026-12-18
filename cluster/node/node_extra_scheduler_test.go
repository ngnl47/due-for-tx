package node

import (
	"sync/atomic"
	"testing"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
)

// Node 已接受并成功转交后，停止丢弃必须由唯一消费者结算，不能重新调用入口拒绝。
func TestActorRouteDiscard(t *testing.T) {
	var (
		posts, discards, rejected atomic.Int32
		n                         = newTestNode(t)
		entered                   = make(chan struct{})
		resume                    = make(chan struct{})
		body                      = &trackedRequestBuffer{}
		k                         = testKind(t, n, "room", 2, func(c Context, _ any) ([]byte, error) {
			if c.Seq() != 1 {
				t.Error("已停止仍开工")
				return nil, nil
			}
			close(entered)
			<-resume
			return nil, nil
		})
	)
	n.router.SetPostRouteHandler(func(c Context) {
		if c.Seq() == 2 {
			posts.Add(1)
		}
	})
	if err := k.Expose(1, ActorRoute{RouteOptions: InternalRoute, Handler: func(c Context) {
		if err := c.Next(); err != nil {
			rejected.Add(1)
		}
	}, Discard: func(c Context) {
		if c.UID() != 9 || c.Seq() != 2 || body.releases.Load() != 0 {
			t.Error("入口错误或丢弃时请求已被回收")
		}
		discards.Add(1)
	}}); err != nil {
		t.Fatal(err)
	}
	setWorking(n)
	a := testActor(t, k, 9)
	if err := a.Deliver(9, &cluster.Message{Route: 1, Seq: 1}); err != nil {
		t.Fatal(err)
	}
	waitActorReplyRegression(t, entered)
	if err := n.router.deliver("", "other", nil, 0, 9, 2, 1, body); err != nil {
		t.Fatal(err)
	}
	n.router.handle(<-n.router.receive())
	if err := a.Deliver(9, &cluster.Message{Route: 1, Seq: 3}); err != nil {
		t.Fatal(err)
	}
	a.RequestStop()
	close(resume)
	waitActorReplyRegression(t, a.Done())
	if discards.Load() != 1 || rejected.Load() != 0 || posts.Load() != 1 || body.releases.Load() != 1 {
		t.Fatal("丢弃结算或资源回收次数不符")
	}
}

// 走真实解包和 Router 路径，内部方法不会因为注册在 Kind 上而对外可见。
func TestActorRouteProvider(t *testing.T) {
	var (
		n    = newTestNode(t, WithMessageFailureHandler(func(cluster.MessageFailure) {}))
		seen = make(chan int64, 1)
		k    = testKind(t, n, "role", 2, func(c Context, _ any) ([]byte, error) { seen <- c.Actor().ID(); return nil, nil })
	)
	if err := k.AddMethod(2, func(Context, any) ([]byte, error) { t.Error("未经公开调用内部方法"); return nil, nil }); err != nil {
		t.Fatal(err)
	}
	if err := k.Expose(1, ActorRoute{Handler: func(c Context) {
		if err := c.Next(); err != nil {
			t.Error(err)
		}
	}}); err != nil {
		t.Fatal(err)
	}
	setWorking(n)
	testActor(t, k, 11)
	p := &provider{node: n}
	for _, id := range []int32{2, 1} {
		if err := p.Deliver(t.Context(), "gate", "", 9, 11, packTestMessage(t, id)); err != nil {
			t.Fatal(err)
		}
	}
	req := waitActorReplyRegression(t, n.router.receive())
	if req.Route() != 1 || len(n.router.receive()) != 0 {
		t.Fatal("内部方法进入 Router")
	}
	n.router.handle(req)
	if waitActorReplyRegression(t, seen) != 11 {
		t.Fatal("首包未到达目标")
	}
	if err := k.Expose(2, ActorRoute{}); !errors.Is(err, errors.ErrIllegalOperation) {
		t.Fatal(err)
	}
}
