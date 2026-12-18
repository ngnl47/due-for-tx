package node

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
)

// 只统计所有权测试关心的释放次数。
type trackedRequestBuffer struct {
	buffer.Buffer
	releases atomic.Int32
}

func (b *trackedRequestBuffer) Release() {
	b.releases.Add(1)
}

// 使用原生池。转交后，旧路由返回与 Actor 首次登记 Defer 之间没有同步关系。
func TestRequestHandoffConcurrentDefer(t *testing.T) {
	var (
		n     = newTestNode(t)
		start = make(chan struct{})
		done  = make(chan struct{})
	)
	k := testKind(t, n, "role", 1, func(ctx Context, _ any) ([]byte, error) {
		<-start
		ctx.Defer(func() { close(done) })
		return nil, nil
	})
	if err := k.Expose(1, ActorRoute{Handler: func(ctx Context) {
		if err := ctx.Next(); err != nil {
			t.Fatal(err)
		}
		close(start)
	}}); err != nil {
		t.Fatal(err)
	}
	setWorking(n)
	testActor(t, k, 7)
	if err := n.router.deliver("gate", "", nil, 1, 7, 1, 1, nil); err != nil {
		t.Fatal(err)
	}
	n.router.handle(<-n.router.receive())
	waitActorReplyRegression(t, done)
}

// 第一条请求已在 Actor 归还，原路由栈尚未返回。让第二条请求确定复用该地址。
func TestRequestHandoffReuse(t *testing.T) {
	var (
		a               *Actor
		first           *request
		deferred, posts atomic.Int32
		n               = newTestNode(t)
		entered         = make(chan struct{}, 1)
		resume          = make(chan struct{})
		body            = &trackedRequestBuffer{}
	)
	n.router.SetPostRouteHandler(func(ctx Context) {
		if ctx.Seq() == 2 {
			posts.Add(1)
		}
	})
	k := testKind(t, n, "role", 1, func(ctx Context, _ any) ([]byte, error) {
		if ctx.Seq() == 1 {
			entered <- struct{}{}
			return nil, nil
		}
		if ctx != first || ctx.Actor() != a {
			t.Error("复用后的请求未归属目标 Actor")
		}
		ctx.Defer(func() { deferred.Add(1) })
		entered <- struct{}{}
		<-resume
		if ctx.UID() != 7 || ctx.Seq() != 2 {
			t.Errorf("执行中身份被覆盖，UID=%d Seq=%d", ctx.UID(), ctx.Seq())
		}
		return nil, nil
	})
	// 在同一邮箱内用独立的事件对象确认首条请求已经归还。
	if err := k.AddEventHandler(cluster.Connect, func(Context) { entered <- struct{}{} }); err != nil {
		t.Fatal(err)
	}
	if err := k.Expose(1, ActorRoute{Handler: func(ctx Context) {
		ctx.Defer(func() { t.Error("已转交的路由不应执行原 Defer") })
		if err := ctx.Next(); err != nil {
			t.Fatal(err)
		}
		waitActorReplyRegression(t, entered)
		// 同一串行域的屏障确认第一次回池结束。替换空闲池，避免依赖 sync.Pool 的命中率。
		if err := a.send(&event{node: n, ctx: t.Context(), event: cluster.Connect}, false); err != nil {
			t.Fatal(err)
		}
		waitActorReplyRegression(t, entered)
		n.reqPool = &sync.Pool{New: func() any { return first }}
		if err := a.Deliver(7, &cluster.Message{Route: 1, Seq: 2, Data: []byte{2}}); err != nil {
			t.Fatal(err)
		}
		waitActorReplyRegression(t, entered)
	}}); err != nil {
		t.Fatal(err)
	}
	setWorking(n)
	a = testActor(t, k, 7)
	if err := n.router.deliver("gate", "", nil, 1, 7, 1, 1, body); err != nil {
		t.Fatal(err)
	}
	first = <-n.router.receive()
	n.router.handle(first)
	if deferred.Load() != 0 || posts.Load() != 0 {
		t.Errorf("旧栈提前执行了第二条请求的 Defer=%d PostRoute=%d", deferred.Load(), posts.Load())
	}
	close(resume)
	a.RequestStop()
	waitActorReplyRegression(t, a.Done())
	if body.releases.Load() != 1 || deferred.Load() != 1 || posts.Load() != 1 {
		t.Errorf("释放=%d Defer=%d PostRoute=%d", body.releases.Load(), deferred.Load(), posts.Load())
	}
}

// 阻塞真实消费者并填满邮箱。入队失败后原 Handler 仍能反馈并负责收尾。
func TestRequestHandoffRejected(t *testing.T) {
	var (
		deferred, posts int
		n               = newTestNode(t)
		body            = &trackedRequestBuffer{}
		entered         = make(chan struct{})
		resume          = make(chan struct{})
	)
	n.router.SetPostRouteHandler(func(ctx Context) {
		if ctx.Seq() == 1 {
			posts++
		}
	})
	k := testKind(t, n, "role", 1, func(c Context, _ any) ([]byte, error) {
		if c.Seq() == 3 {
			close(entered)
			<-resume
		}
		return nil, nil
	})
	if err := k.Expose(1, ActorRoute{Handler: func(ctx Context) {
		ctx.Defer(func() { deferred++ })
		if err := ctx.Next(); !errors.Is(err, errors.ErrActorMailboxFull) {
			t.Fatalf("应返回入队错误，得到 %v", err)
		}
		if ctx.UID() != 7 || ctx.Seq() != 1 || ctx.Actor() != nil || body.releases.Load() != 0 {
			t.Fatal("拒绝后原调用方丢失请求")
		}
	}}); err != nil {
		t.Fatal(err)
	}
	setWorking(n)
	a := testActor(t, k, 7)
	defer close(resume)
	if err := a.Deliver(7, &cluster.Message{Route: 1, Seq: 3}); err != nil {
		t.Fatal(err)
	}
	waitActorReplyRegression(t, entered)
	if err := a.Deliver(7, &cluster.Message{Route: 1, Seq: 2, Data: []byte{2}}); err != nil {
		t.Fatal(err)
	}
	if err := n.router.deliver("gate", "", nil, 1, 7, 1, 1, body); err != nil {
		t.Fatal(err)
	}
	n.router.handle(<-n.router.receive())
	if deferred != 1 || posts != 1 || body.releases.Load() != 1 {
		t.Fatalf("拒绝后 Defer=%d PostRoute=%d 释放=%d", deferred, posts, body.releases.Load())
	}
}

// 中间件逐层返回时，Task 仍持有原请求。任务结束后才执行收尾并归还 Node 等待计数。
func TestRequestHandoffMiddlewareTask(t *testing.T) {
	var (
		deferred, posts atomic.Int32
		n               = newTestNode(t)
		body            = &trackedRequestBuffer{}
		start           = make(chan struct{})
		next            = func(m *Middleware, ctx Context) { m.Next(ctx) }
	)
	n.router.SetPostRouteHandler(func(ctx Context) { posts.Add(1) })
	n.router.AddRouteHandler(1, func(ctx Context) {
		ctx.Defer(func() { deferred.Add(1) })
		ctx.Task(func(c Context) {
			<-start
			if c.UID() != 7 || c.Seq() != 1 {
				t.Error("任务运行时请求身份已丢失")
			}
			c.Defer(func() { deferred.Add(1) })
		})
	}, RouteOptions{Middlewares: []MiddlewareHandler{next, next}})
	setWorking(n)
	if err := n.router.deliver("gate", "", nil, 1, 7, 1, 1, body); err != nil {
		t.Fatal(err)
	}
	n.router.handle(<-n.router.receive())
	if n.counter.Load() != 1 || deferred.Load() != 0 || posts.Load() != 0 || body.releases.Load() != 0 {
		t.Error("中间件提前收尾")
	}
	close(start)
	n.Close()
	if deferred.Load() != 2 || posts.Load() != 1 || body.releases.Load() != 1 || n.counter.Load() != 0 {
		t.Fatalf("任务结束后 Defer=%d PostRoute=%d 释放=%d 登记=%d", deferred.Load(), posts.Load(), body.releases.Load(), n.counter.Load())
	}
}
