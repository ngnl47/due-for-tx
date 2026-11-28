package gate

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
)

func TestRetainUserBindingDisconnectAndRelease(t *testing.T) {
	f := newGateFixture(t)
	f.start(t)
	ctx := context.Background()
	conn := newGateConn(901, 0)
	f.server.connect(conn)
	release, err := f.gate.RetainUserBinding(1001)
	if err != nil {
		t.Fatal(err)
	}
	p := &provider{gate: f.gate}
	if err = p.Bind(ctx, conn.ID(), 1001); err != nil {
		t.Fatal(err)
	}
	f.server.disconnect(conn)
	f.gate.wg.Wait()
	if online, _ := p.IsOnline(ctx, cluster.User, 1001); online {
		t.Fatal("保留归属不得伪装物理在线")
	}
	assertRetainedGate(t, f, 1001, "test-gate-id")
	// 迟到的失败绑定/显式物理解绑也不能结束逻辑保留资格。
	if err = p.cleanupStaleBinding(ctx, 1001); err != nil {
		t.Fatal(err)
	}
	if err = f.gate.proxy.unbindGate(ctx, conn.ID(), 1001); err != nil {
		t.Fatal(err)
	}
	assertRetainedGate(t, f, 1001, "test-gate-id")
	next, err := f.gate.RetainUserBinding(1001)
	if err != nil {
		t.Fatal(err)
	}
	if err = release(ctx); err != nil {
		t.Fatal(err)
	}
	if err = release(ctx); err != nil {
		t.Fatal(err)
	}
	assertRetainedGate(t, f, 1001, "test-gate-id")
	if err = next(ctx); err != nil {
		t.Fatal(err)
	}
	assertRetainedGate(t, f, 1001, "")
}

func TestRetainUserBindingReleaseErrorAndConcurrency(t *testing.T) {
	f := newGateFixture(t)
	f.start(t)
	ctx := context.Background()
	release, err := f.gate.RetainUserBinding(42)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.locator.BindGate(ctx, 42, "test-gate-id"); err != nil {
		t.Fatal(err)
	}
	failure := errors.New("locator unavailable")
	f.locator.unbindGateErr = failure
	if err = release(ctx); !errors.Is(err, failure) {
		t.Fatalf("解绑错误=%v", err)
	}
	f.locator.unbindGateErr = nil
	next, err := f.gate.RetainUserBinding(42)
	if err != nil {
		t.Fatal(err)
	}
	// 多次重试旧句柄不得重复扣减新资格。
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := release(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	assertRetainedGate(t, f, 42, "test-gate-id")
	if err = next(ctx); err != nil {
		t.Fatal(err)
	}
	assertRetainedGate(t, f, 42, "")
}

func assertRetainedGate(t *testing.T, f *gateFixture, uid int64, want string) {
	t.Helper()
	got, err := f.locator.LocateGate(context.Background(), uid)
	if err != nil || got != want {
		t.Fatalf("归属=%q err=%v, want %q", got, err, want)
	}
}

// 只暂停一次远端操作，后续清理正常执行。
type retentionBarrierLocator struct {
	*gateLocator
	bind    bool
	fail    bool
	calls   atomic.Int32
	entered chan struct{}
	resume  chan struct{}
}

func (l *retentionBarrierLocator) pause(ctx context.Context) error {
	if l.calls.Add(1) != 1 {
		return nil
	}
	close(l.entered)
	select {
	case <-l.resume:
		if l.fail {
			return errors.ErrInvalidArgument
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (l *retentionBarrierLocator) BindGate(ctx context.Context, uid int64, gid string) error {
	if l.bind {
		if err := l.pause(ctx); err != nil {
			return err
		}
	}
	return l.gateLocator.BindGate(ctx, uid, gid)
}
func (l *retentionBarrierLocator) UnbindGate(ctx context.Context, uid int64, gid string) error {
	if !l.bind {
		if err := l.pause(ctx); err != nil {
			return err
		}
	}
	return l.gateLocator.UnbindGate(ctx, uid, gid)
}

func TestRetainReleaseSerializesSameUIDBind(t *testing.T) {
	f := newGateFixture(t)
	g := f.gate
	g.state.Store(int32(cluster.Work))
	t.Cleanup(g.cancel)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	l := &retentionBarrierLocator{gateLocator: f.locator, entered: make(chan struct{}), resume: make(chan struct{})}
	g.opts.locator = l
	release, err := g.RetainUserBinding(100)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.locator.BindGate(ctx, 100, g.opts.id); err != nil {
		t.Fatal(err)
	}
	removed := make(chan error, 1)
	go func() { removed <- release(ctx) }()
	<-l.entered
	conn := &securityConn{id: 1}
	g.handleConnect(conn)
	bound := make(chan error, 1)
	go func() { bound <- (&provider{gate: g}).Bind(ctx, 1, 100) }()
	waitForCondition(t, time.Second, func() bool { return conn.UID() == 100 }, "新物理绑定未开始")
	select {
	case err := <-bound:
		t.Errorf("旧删除尚未结束，新 Locator Bind 提前返回: %v", err)
		bound <- err
	case <-time.After(20 * time.Millisecond):
	}
	close(l.resume)
	if err := <-removed; err != nil {
		t.Fatal(err)
	}
	if err := <-bound; err != nil {
		t.Fatal(err)
	}
	assertRetainedGate(t, f, 100, g.opts.id)
	g.handleDisconnect(conn)
	g.wg.Wait()
}

func TestRetainReleaseDuringFailedRestore(t *testing.T) {
	f := newGateFixture(t)
	g := f.gate
	g.state.Store(int32(cluster.Work))
	t.Cleanup(g.cancel)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	l := &retentionBarrierLocator{gateLocator: f.locator, bind: true, fail: true, entered: make(chan struct{}), resume: make(chan struct{})}
	g.opts.locator = l
	release, err := g.RetainUserBinding(100)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.locator.BindGate(ctx, 100, g.opts.id); err != nil {
		t.Fatal(err)
	}
	conn := &securityConn{id: 1}
	g.handleConnect(conn)
	bound := make(chan error, 1)
	go func() { bound <- (&provider{gate: g}).Bind(ctx, 1, 100) }()
	<-l.entered
	released := make(chan error, 1)
	go func() { released <- release(ctx) }()
	// 基线 release 可在临时在线状态下提前返回；修复后随同 UID Bind 完成。
	select {
	case err := <-released:
		released <- err
	case <-time.After(20 * time.Millisecond):
	}
	close(l.resume)
	if err := <-bound; !errors.Is(err, errors.ErrInvalidArgument) {
		t.Fatalf("恢复结果=%v", err)
	}
	if err := <-released; err != nil {
		t.Fatal(err)
	}
	assertRetainedGate(t, f, 100, "")
	g.handleDisconnect(conn)
	g.wg.Wait()
}

func TestRetainSuccessfulReleaseIsTerminal(t *testing.T) {
	f := newGateFixture(t)
	f.start(t)
	release, err := f.gate.RetainUserBinding(100)
	if err != nil {
		t.Fatal(err)
	}
	if err := release(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.locator.unbindGateErr = errors.ErrInvalidArgument
	if err := release(context.Background()); err != nil {
		t.Fatalf("成功释放再次访问 Locator: %v", err)
	}
	f.locator.unbindGateErr = nil
}

func TestRetainDifferentUIDNotBlockedByRelease(t *testing.T) {
	f := newGateFixture(t)
	g := f.gate
	g.state.Store(int32(cluster.Work))
	t.Cleanup(g.cancel)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	l := &retentionBarrierLocator{gateLocator: f.locator, entered: make(chan struct{}), resume: make(chan struct{})}
	g.opts.locator = l
	release, err := g.RetainUserBinding(100)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- release(ctx) }()
	<-l.entered
	other := make(chan error, 1)
	go func() {
		r, e := g.RetainUserBinding(100 + bindingShardNum)
		if e == nil {
			e = r(ctx)
		}
		other <- e
	}()
	select {
	case err := <-other:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("无关 UID 被相同分片的远端清理阻塞")
	}
	close(l.resume)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestRetainChangeUIDAndFinalRelease(t *testing.T) {
	f := newGateFixture(t)
	g := f.gate
	g.state.Store(int32(cluster.Work))
	t.Cleanup(g.cancel)
	ctx := context.Background()
	p := &provider{gate: g}
	for i := int64(1); i <= 2000; i++ {
		uid := 2 * i
		conn := &securityConn{id: i}
		g.handleConnect(conn)
		release, err := g.RetainUserBinding(uid)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Bind(ctx, i, uid); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		done := make(chan error, 2)
		go func() { <-start; done <- p.Bind(ctx, i, uid+1) }()
		go func() { <-start; done <- release(ctx) }()
		close(start)
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		owner, err := f.locator.LocateGate(ctx, uid)
		g.handleDisconnect(conn)
		if err != nil || owner != "" {
			g.wg.Wait()
			t.Fatalf("第%d次改绑后旧 UID=%d 遗留 owner=%q err=%v", i, uid, owner, err)
		}
	}
	g.wg.Wait()
}
