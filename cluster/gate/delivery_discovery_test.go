package gate

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/internal/link"
	"github.com/dobyte/due/v2/registry"
)

type senderWatcher struct {
	changes chan []*registry.ServiceInstance
	stopped chan struct{}
	once    sync.Once
}

func (w *senderWatcher) Next() ([]*registry.ServiceInstance, error) {
	select {
	case v := <-w.changes:
		return v, nil
	case <-w.stopped:
		return nil, errors.ErrWatcherStopped
	}
}
func (w *senderWatcher) Stop() error { w.once.Do(func() { close(w.stopped) }); return nil }

type senderRegistry struct {
	*gateRegistry
	watcher *senderWatcher
}

func (r *senderRegistry) Watch(context.Context, string) (registry.Watcher, error) {
	return r.watcher, nil
}

// 发送器退役后，由 Gate 原生 Watch 承接成员更新和摘除，Registry 所有者负责最终关闭订阅。
func TestGateNativeDiscoveryLifecycle(t *testing.T) {
	f := newGateFixture(t)
	w := &senderWatcher{changes: make(chan []*registry.ServiceInstance, 1), stopped: make(chan struct{})}
	t.Cleanup(func() { _ = w.Stop() })
	f.gate.opts.registry = &senderRegistry{gateRegistry: f.registry, watcher: w}
	f.gate.proxy = newProxy(f.gate)
	f.start(t)
	w.changes <- []*registry.ServiceInstance{{ID: "game", Name: "node", Kind: "node", State: cluster.Work.String(), Endpoint: "drpc://127.0.0.1:12345"}}
	waitForCondition(t, time.Second, func() bool { return f.gate.proxy.nodeLinker.HasNode("game") }, "未接收首份 Node 名单")
	w.changes <- []*registry.ServiceInstance{{ID: "room", Name: "node", Kind: "node", State: cluster.Work.String(), Endpoint: "drpc://127.0.0.1:23456"}}
	waitForCondition(t, time.Second, func() bool {
		return !f.gate.proxy.nodeLinker.HasNode("game") && f.gate.proxy.nodeLinker.HasNode("room")
	}, "名单未更新")
	// 摘除后的端点错误由原生 NodeLinker 返回，不保留 Gate 专属发送 API。
	if err := f.gate.proxy.nodeLinker.Deliver(t.Context(), &link.DeliverArgs{NID: "game", Buffer: buffer.NewBytes(nil)}); !errors.Is(err, errors.ErrNotFoundEndpoint) {
		t.Fatalf("摘除后发送=%v", err)
	}
	f.gate.Close()
	f.gate.Destroy()
	// 原生 Watch 的 Next 可阻塞；共享 Registry 在所有 Node/Gate 销毁后关闭。
	if err := w.Stop(); err != nil {
		t.Fatal(err)
	}
}
