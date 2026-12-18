package node

import (
	"testing"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
)

func TestNodeMessageFailures(t *testing.T) {
	counts := make(map[cluster.MessageFailure]int)
	n, loc, _ := stubNode(t, WithMessageFailureHandler(func(f cluster.MessageFailure) { counts[f]++ }))
	k := testKind(t, n, "room", 1, ignoreMessage)
	if err := k.Expose(1, ActorRoute{RouteOptions: StatefulRoute, Bound: true, Handler: func(Context) {}}); err != nil {
		t.Fatal(err)
	}
	p := &provider{node: n}
	deliver := func(route int32, uid int64) error {
		return p.Deliver(t.Context(), "gate", "", 1, uid, packTestMessage(t, route))
	}
	if err := deliver(1, 2); !errors.Is(err, errors.ErrNodeShutdown) {
		t.Fatal(err)
	}
	setWorking(n)
	if err := p.Deliver(t.Context(), "gate", "", 1, 2, buffer.NewBytes([]byte{1})); err == nil {
		t.Fatal("坏帧未被拒绝")
	}
	for range 3 {
		if err := deliver(404, 2); err != nil {
			t.Fatalf("未注册路由应静默丢弃 %v", err)
		}
	}
	if err := deliver(1, 0); !errors.Is(err, errors.ErrInvalidArgument) {
		t.Fatal(err)
	}
	loc.nid = "another-node"
	if err := deliver(1, 2); !errors.Is(err, errors.ErrNotFoundSession) {
		t.Fatal(err)
	}
	// 已交给 Next 的错误保留给调用方，不能再记为 Node 路由拒绝。
	req := n.reqPool.Get().(*request)
	req.uid, req.route, req.method = 100, 1, n.router.routes[1].method
	if err := req.Next(); !errors.Is(err, errors.ErrNotBindActor) {
		t.Fatal(err)
	}
	req.release()
	n.router.close()
	if err := n.router.deliver("gate", "", nil, 1, 2, 1, 1, nil); err == nil {
		t.Fatal("关闭队列后仍接纳")
	}
	if counts[cluster.MessageShutdown] != 1 || counts[cluster.MessageUnpack] != 1 || counts[cluster.MessageRoute] != 3 || counts[cluster.MessageUID] != 1 || counts[cluster.MessageSession] != 1 || counts[cluster.MessageEnqueue] != 1 || len(counts) != 6 {
		t.Fatalf("本地失败次数错误 %v", counts)
	}
}
