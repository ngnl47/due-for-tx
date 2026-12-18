package node

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
)

func testKind(t testing.TB, n *Node, name string, capacity int, fn ActorHandler) *ActorKind {
	t.Helper()
	k, err := n.Proxy().RegisterActorKind(name, capacity, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := k.AddMethod(1, fn); err != nil {
		t.Fatal(err)
	}
	return k
}

func testActor(t testing.TB, k *ActorKind, id int64) *Actor {
	t.Helper()
	a, created, err := k.Activate(t.Context(), id)
	if err != nil || !created {
		t.Fatalf("激活 %d 失败，created=%v err=%v", id, created, err)
	}
	t.Cleanup(func() {
		a.RequestStop()
		select {
		case <-a.Done():
		case <-time.After(3 * time.Second):
			t.Error("Actor 未实际退出")
		}
	})
	return a
}

func ignoreMessage(Context, any) ([]byte, error) { return nil, nil }

func TestActorStaticFirstMessage(t *testing.T) {
	var (
		n    = newTestNode(t)
		seen = make(chan [2]int64, 2)
		k    = testKind(t, n, "role", 2, func(c Context, _ any) ([]byte, error) {
			seen <- [2]int64{c.Actor().ID(), c.UID()}
			return nil, nil
		})
	)
	if _, err := n.Proxy().RegisterActorKind("role", 1, nil); err == nil {
		t.Fatal("重复 Kind")
	}
	if err := k.AddMethod(1, ignoreMessage); err == nil {
		t.Fatal("重复方法")
	}
	if err := k.AddMethod(2, ignoreMessage); err != nil {
		t.Fatal(err)
	}
	expose := ActorRoute{Handler: func(c Context) {
		if err := c.Next(); err != nil {
			t.Fatal(err)
		}
	}}
	if err := k.Expose(1, expose); err != nil {
		t.Fatal(err)
	}
	if err := k.Expose(1, expose); err == nil {
		t.Fatal("重复公开")
	}
	n.router.AddRouteHandler(1, func(Context) { t.Error("公开路由被覆盖") })
	n.router.AddRouteHandler(2, func(Context) {})
	if err := k.Expose(2, expose); err == nil {
		t.Fatal("已有路由被覆盖")
	}
	if err := k.Expose(3, expose); err == nil {
		t.Fatal("未装配的方法")
	}
	if n.router.routes[2].method != nil {
		t.Fatal("内部方法被公开")
	}
	setWorking(n)
	if err := k.AddMethod(3, ignoreMessage); err == nil {
		t.Fatal("运行中变更方法")
	}
	if a, err := k.Lookup(7); a != nil || !errors.Is(err, errors.ErrNotFoundActor) || n.counter.Load() != 0 {
		t.Fatal("只查意外激活", a, err)
	}
	for _, id := range []int64{7, 8} {
		testActor(t, k, id)
		if err := n.router.deliver("gate", "", nil, 1, id, 1, 1, nil); err != nil {
			t.Fatal(err)
		}
		n.router.handle(<-n.router.receive())
		if v := waitActorReplyRegression(t, seen); v != [2]int64{id, id} {
			t.Fatal("首包错投", v)
		}
	}
}

func TestActorActivationAndGeneration(t *testing.T) {
	var (
		wg      sync.WaitGroup
		created atomic.Int32
		n       = newTestNode(t)
		k       = testKind(t, n, "role", 1, ignoreMessage)
		other   = testKind(t, n, "room", 1, ignoreMessage)
		handles [32]*Actor
	)
	setWorking(n)
	for i := range handles {
		wg.Go(func() {
			a, fresh, err := k.Activate(t.Context(), 7)
			if err != nil {
				t.Error(err)
				return
			}
			if fresh {
				created.Add(1)
			}
			handles[i] = a
		})
	}
	wg.Wait()
	old := handles[0]
	if created.Load() != 1 || n.counter.Load() != 1 {
		t.Fatal("重复激活")
	}
	for _, a := range handles {
		if a != old {
			t.Fatal("同一 ID 多实例")
		}
	}
	if testActor(t, other, 7) == old {
		t.Fatal("跨 Kind 共用实例")
	}
	if !old.RequestStop() {
		t.Fatal("本代未停止")
	}
	waitActorReplyRegression(t, old.Done())
	next := testActor(t, k, 7)
	if old.RequestStop() || old == next {
		t.Fatal("旧句柄误停新一代")
	}
	if err := old.Deliver(7, &cluster.Message{Route: 1}); !errors.Is(err, errors.ErrActorNotStarted) {
		t.Fatal(err)
	}
	if got, err := k.Lookup(7); got != next || err != nil {
		t.Fatal("后继丢失", err)
	}
	if err := n.setState(cluster.Busy); err != nil {
		t.Fatal(err)
	}
	if got, fresh, err := k.Activate(t.Context(), 7); got != next || fresh || err != nil {
		t.Fatal("Busy 拒绝热访问")
	}
	if _, err := k.Lookup(8); !errors.Is(err, errors.ErrNodeBusy) {
		t.Errorf("Busy 节点未命中时应拒绝冷访问，得到 %v", err)
	}
	if _, _, err := k.Activate(t.Context(), 8); !errors.Is(err, errors.ErrNodeBusy) {
		t.Fatal("Busy 冷激活")
	}
	n.Close()
	if _, err := k.Lookup(7); !errors.Is(err, errors.ErrNodeShutdown) || n.counter.Load() != 0 {
		t.Fatal("停服后误报缺失或未归零", err)
	}
}

func TestActorFullStopAndCompletion(t *testing.T) {
	var (
		n       = newTestNode(t)
		entered = make(chan struct{})
		stop    = make(chan struct{})
		release = make(chan struct{})
		results = make(chan ActorResult, 3)
		k       = testKind(t, n, "actor", 1, func(c Context, input any) ([]byte, error) {
			if c.Actor().ID() == 7 {
				close(entered)
				<-stop
				if !c.Actor().RequestStop() {
					t.Error("自停失败")
				}
				<-release
			}
			return input.([]byte), nil
		})
	)
	setWorking(n)
	a := testActor(t, k, 7)
	b := testActor(t, k, 8)
	finish := func(r ActorResult) { results <- r }
	if err := a.Submit(t.Context(), 5, 1, []byte("running"), finish); err != nil {
		t.Fatal(err)
	}
	waitActorReplyRegression(t, entered)
	if err := a.Submit(t.Context(), 5, 1, []byte("queued"), finish); err != nil {
		t.Fatal(err)
	}
	if err := a.Deliver(5, &cluster.Message{Route: 1}); !errors.Is(err, errors.ErrActorMailboxFull) {
		t.Fatalf("满载未立即拒绝 %v", err)
	}
	if err := b.Submit(t.Context(), 6, 1, []byte("other"), finish); err != nil {
		t.Fatal(err)
	}
	if r := waitActorReplyRegression(t, results); string(r.Body) != "other" {
		t.Fatal("其他实体受阻")
	}
	close(stop)
	waitActorReplyRegression(t, a.stop)
	if _, _, err := k.Activate(t.Context(), 7); !errors.Is(err, errors.ErrActorNotStarted) {
		t.Fatal("停止中允许重建", err)
	}
	if a.RequestStop() {
		t.Fatal("重复停止")
	}
	select {
	case <-a.Done():
		t.Fatal("已开工尚未结束")
	default:
	}
	close(release)
	waitActorReplyRegression(t, a.Done())
	if r := waitActorReplyRegression(t, results); r.State != ActorReturned || string(r.Body) != "running" {
		t.Fatal(r)
	}
	if r := waitActorReplyRegression(t, results); r.State != ActorSkipped || r.Err == nil {
		t.Fatal(r)
	}
	if len(results) != 0 {
		t.Fatal("重复结算")
	}
	testActor(t, k, 7)
}

func TestActorPanicAndCancellation(t *testing.T) {
	var (
		n       = newTestNode(t)
		results = make(chan ActorResult, 3)
		entered = make(chan struct{})
		release = make(chan struct{})
		k       = testKind(t, n, "role", 1, func(c Context, input any) ([]byte, error) {
			switch input {
			case "panic":
				close(entered)
				<-release
				panic("无法推断业务是否已提交")
			case "skip":
				t.Error("已取消的排队消息仍开工")
			}
			return nil, errStub
		})
	)
	setWorking(n)
	a := testActor(t, k, 1)
	send := func(ctx context.Context, input string) error {
		return a.Submit(ctx, 1, 1, input, func(r ActorResult) { results <- r })
	}
	if err := send(t.Context(), "panic"); err != nil {
		t.Fatal(err)
	}
	waitActorReplyRegression(t, entered)
	ctx, cancel := context.WithCancel(t.Context())
	if err := send(ctx, "skip"); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := send(ctx, "reject"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(release)
	if r := waitActorReplyRegression(t, results); r.State != ActorPanicked || r.Err == nil {
		t.Fatal(r)
	}
	if r := waitActorReplyRegression(t, results); r.State != ActorSkipped || !errors.Is(r.Err, context.Canceled) {
		t.Fatal(r)
	}
	if err := send(t.Context(), "normal"); err != nil {
		t.Fatal(err)
	}
	if r := waitActorReplyRegression(t, results); r.State != ActorReturned || r.Err != errStub {
		t.Fatal(r)
	}
}

// 固定一条正在执行和一条已排队的消息，其余提交与停止竞争。按消息检查，不能靠总数互相抵消。
func TestActorConcurrentSettlement(t *testing.T) {
	type record struct {
		err               error
		runs, completions int
		state             ActorResultState
	}
	var (
		wg      sync.WaitGroup
		stops   atomic.Int32
		records [66]record
		n       = newTestNode(t)
		entered = make(chan struct{})
		release = make(chan struct{})
		start   = make(chan struct{})
		k       = testKind(t, n, "role", 8, func(_ Context, input any) ([]byte, error) {
			i := input.(int)
			records[i].runs++
			if i == 0 {
				close(entered)
				<-release
			}
			return nil, nil
		})
	)
	setWorking(n)
	a := testActor(t, k, 1)
	submit := func(i int) {
		r := &records[i]
		r.err = a.Submit(context.Background(), 1, 1, i, func(result ActorResult) {
			r.completions++
			r.state = result.State
		})
	}
	submit(0)
	waitActorReplyRegression(t, entered)
	submit(1)
	for i := range records[2:] {
		wg.Go(func() {
			<-start
			submit(i + 2)
		})
	}
	for range 8 {
		wg.Go(func() {
			<-start
			if a.RequestStop() {
				stops.Add(1)
			}
		})
	}
	close(start)
	waitActorReplyRegression(t, a.stop)
	close(release)
	wg.Wait()
	waitActorReplyRegression(t, a.Done())
	if stops.Load() != 1 || records[0].err != nil || records[1].err != nil {
		t.Fatal("首次停止或预置消息未按约接纳")
	}
	for i, r := range records {
		if r.err != nil {
			if r.runs != 0 || r.completions != 0 || (!errors.Is(r.err, errors.ErrActorMailboxFull) && !errors.Is(r.err, errors.ErrActorNotStarted)) {
				t.Fatalf("拒绝 %d 结算错误 %+v", i, r)
			}
			continue
		}
		if r.completions != 1 || (i == 0 && (r.runs != 1 || r.state != ActorReturned)) || (i != 0 && (r.runs != 0 || r.state != ActorSkipped)) {
			t.Fatalf("接纳 %d 结算错误 %+v", i, r)
		}
	}
}

func TestActorActivationRacesClose(t *testing.T) {
	var (
		wg      sync.WaitGroup
		created atomic.Int32
		handles [16]*Actor
		n       = newTestNode(t)
		k       = testKind(t, n, "role", 1, ignoreMessage)
		start   = make(chan struct{})
	)
	setWorking(n)
	for i := range handles {
		wg.Go(func() {
			<-start
			a, fresh, err := k.Activate(t.Context(), 7)
			if err != nil && !errors.Is(err, errors.ErrNodeShutdown) {
				t.Error(err)
			}
			if fresh {
				created.Add(1)
			}
			handles[i] = a
		})
	}
	close(start)
	n.Close()
	wg.Wait()
	for _, a := range handles {
		if a != nil {
			waitActorReplyRegression(t, a.Done())
		}
	}
	if created.Load() > 1 || len(k.actors) != 0 || n.counter.Load() != 0 || !n.isShut() {
		t.Fatal("关闭时重复激活或遗漏在途实例")
	}
}

type testActorCounters struct {
	created, removed atomic.Int32
}

func (c *testActorCounters) Activated() { c.created.Add(1) }
func (c *testActorCounters) Removed()   { c.removed.Add(1) }

func TestActorCountersFollowInstanceTable(t *testing.T) {
	var (
		counters testActorCounters
		n        = newTestNode(t)
	)
	k, err := n.Proxy().RegisterActorKind("room", 1, &counters)
	if err != nil {
		t.Fatal(err)
	}
	if err = k.AddMethod(1, func(c Context, _ any) ([]byte, error) {
		c.Actor().RequestStop()
		c.Actor().RequestStop()
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	setWorking(n)
	a := testActor(t, k, 1)
	if _, fresh, err := k.Activate(t.Context(), 1); err != nil || fresh {
		t.Fatal("复用失败", err)
	}
	if _, _, err := k.Activate(t.Context(), 0); err == nil {
		t.Fatal("无效 ID 未拒绝")
	}
	if counters.created.Load() != 1 || counters.removed.Load() != 0 {
		t.Fatal("复用或拒绝改变计数")
	}
	if err = a.Deliver(1, &cluster.Message{Route: 1}); err != nil {
		t.Fatal(err)
	}
	waitActorReplyRegression(t, a.Done())
	if counters.removed.Load() != 1 {
		t.Fatal("自停未按实际移除计数")
	}
	testActor(t, k, 1)
	testActor(t, k, 2)
	n.Close()
	if counters.created.Load() != 3 || counters.removed.Load() != 3 {
		t.Fatal("关闭或换代计数不符")
	}
}
