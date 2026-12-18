package node

import (
	"sync"
	"testing"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
)

// 迁移原调度器的用户索引测试。换绑不重派已接纳的请求，旧实例退出只移除仍属于自己的绑定。
func TestActorBindingIsolation(t *testing.T) {
	var (
		n      = newTestNode(t)
		start  = make(chan struct{})
		resume = make(chan struct{})
		seen   = make(chan [2]int64, 2)
		k      = testKind(t, n, "room", 2, func(ctx Context, _ any) ([]byte, error) {
			if ctx.Actor().ID() == 1 {
				close(start)
				<-resume
			}
			seen <- [2]int64{ctx.Actor().ID(), ctx.UID()}
			return nil, nil
		})
		other = testKind(t, n, "arena", 1, ignoreMessage)
	)
	if err := k.Expose(1, ActorRoute{Bound: true, Handler: func(c Context) {
		if err := c.Next(); err != nil {
			t.Error(err)
		}
	}}); err != nil {
		t.Fatal(err)
	}
	setWorking(n)
	first := testActor(t, k, 1)
	next := testActor(t, k, 2)
	independent := testActor(t, other, 1)
	if err := first.Bind(0); !errors.Is(err, errors.ErrInvalidArgument) {
		t.Fatal(err)
	}
	for _, a := range []*Actor{first, independent} {
		if err := a.Bind(7); err != nil {
			t.Fatal(err)
		}
	}
	if err := first.Bind(8); err != nil {
		t.Fatal(err)
	}
	send := func() {
		if err := n.router.deliver("gate", "", nil, 1, 7, 1, 1, nil); err != nil {
			t.Fatal(err)
		}
		n.router.handle(<-n.router.receive())
	}
	send()
	waitActorReplyRegression(t, start)
	if err := next.Bind(7); err != nil {
		t.Fatal(err)
	}
	if first.Unbind(7) {
		t.Fatal("旧绑定误删新目标")
	}
	send()
	if got := waitActorReplyRegression(t, seen); got != [2]int64{2, 7} {
		t.Fatal(got)
	}
	first.RequestStop()
	close(resume)
	waitActorReplyRegression(t, first.Done())
	if got := waitActorReplyRegression(t, seen); got != [2]int64{1, 7} {
		t.Fatal(got)
	}
	if _, err := k.LookupBound(8); !errors.Is(err, errors.ErrNotBindActor) {
		t.Fatal(err)
	}
	if got, err := k.LookupBound(7); got != next || err != nil {
		t.Fatal("退出误删新绑定")
	}
	if got, err := other.LookupBound(7); got != independent || err != nil {
		t.Fatal("跨 Kind 干扰")
	}
	if !next.Unbind(7) || next.Unbind(7) {
		t.Fatal("重复解绑")
	}
}

func TestActorBindRacesStop(t *testing.T) {
	var (
		wg sync.WaitGroup
		n  = newTestNode(t)
		k  = testKind(t, n, "room", 1, ignoreMessage)
	)
	setWorking(n)
	a := testActor(t, k, 1)
	for i := range 8 {
		wg.Go(func() {
			for range 128 {
				uid := int64(i%3 + 1)
				if err := a.Bind(uid); err != nil && !errors.Is(err, errors.ErrActorNotStarted) {
					t.Error(err)
				}
				k.LookupBound(uid)
				a.Unbind(uid)
			}
		})
	}
	a.RequestStop()
	waitActorReplyRegression(t, a.Done())
	wg.Wait()
	if len(k.bindings) != 0 || len(k.actors) != 0 {
		t.Fatal("退出后绑定残留")
	}
}

func BenchmarkSchedulerLoadActor(b *testing.B) {
	n := newTestNode(b)
	k := testKind(b, n, "room", 1, ignoreMessage)
	setWorking(n)
	a := testActor(b, k, 7)
	if err := a.Bind(1); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if got, err := k.LookupBound(1); got != a || err != nil {
			b.Fatal(err)
		}
	}
}

// 只查不能把 Hang、停止或取消解释成缺失。
func TestActorAdmission(t *testing.T) {
	n := newTestNode(t)
	k := testKind(t, n, "role", 1, ignoreMessage)
	if _, _, err := k.Activate(t.Context(), 1); !errors.Is(err, errors.ErrNodeShutdown) {
		t.Fatal(err)
	}
	setWorking(n)
	if _, err := n.Proxy().RegisterActorKind("late", 1, nil); err == nil {
		t.Fatal("运行中注册")
	}
	if _, _, err := k.Activate(t.Context(), 0); !errors.Is(err, errors.ErrInvalidArgument) {
		t.Fatal(err)
	}
	a := testActor(t, k, 1)
	if err := a.Deliver(1, &cluster.Message{Route: 123}); !errors.Is(err, errors.ErrUnregisterRoute) {
		t.Fatal(err)
	}
	n.state.Store(int32(cluster.Hang))
	if _, err := k.Lookup(2); !errors.Is(err, errors.ErrNodeShutdown) {
		t.Fatal(err)
	}
	if _, _, err := k.Activate(t.Context(), 1); !errors.Is(err, errors.ErrNodeShutdown) {
		t.Fatal(err)
	}
	if err := a.Deliver(1, &cluster.Message{Route: 1}); err == nil {
		t.Fatal("Hang 接纳新消息")
	}
}
