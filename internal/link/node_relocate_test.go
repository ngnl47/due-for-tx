package link

import (
	"context"
	"testing"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/internal/transporter/node"
	"github.com/dobyte/due/v2/registry"
)

// 发送回调是分界：端点尚未确定时可重查一次；进入发送后无论结果如何都不得改派。
func TestGateRelocateBeforeSend(t *testing.T) {
	_, addr := startNodeServer(t, &nodeProviderStub{})
	for _, tc := range []struct {
		name                        string
		kind                        cluster.Kind
		cached, owner               string
		locateErr, sendErr, wantErr error
		queries, sends              int
	}{
		{name: "缓存正常", kind: cluster.Gate, cached: "b", owner: "b", sends: 1},
		{name: "遗漏通知同次恢复", kind: cluster.Gate, cached: "a", owner: "b", queries: 1, sends: 1},
		{name: "权威仍为旧宿主", kind: cluster.Gate, cached: "a", owner: "a", queries: 1, wantErr: errors.ErrNotFoundEndpoint},
		{name: "权威无绑定", kind: cluster.Gate, cached: "a", queries: 1, wantErr: errors.ErrNotFoundUserLocation},
		{name: "重查取消", kind: cluster.Gate, cached: "a", locateErr: context.Canceled, queries: 1, wantErr: context.Canceled},
		{name: "新宿主也不可用", kind: cluster.Gate, cached: "a", owner: "c", queries: 1, wantErr: errors.ErrNotFoundEndpoint},
		{name: "发送超时不重投", kind: cluster.Gate, cached: "b", owner: "c", sendErr: context.DeadlineExceeded, sends: 1, wantErr: context.DeadlineExceeded},
		{name: "重定位后发送超时不重投", kind: cluster.Gate, cached: "a", owner: "b", sendErr: context.DeadlineExceeded, queries: 1, sends: 1, wantErr: context.DeadlineExceeded},
		{name: "Node 自身绑定不变", kind: cluster.Node, cached: "a", owner: "b", wantErr: errors.ErrNotFoundEndpoint},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queries, sends, bindings := 0, 0, 0
			opts := baseLinkOptions()
			opts.Kind, opts.ID = tc.kind, "a"
			opts.WaitHandler = func() bool { bindings++; return true }
			opts.DoneHandler = func() bool { bindings--; return true }
			opts.Locator = &locatorStub{
				locateNodeFn: func(ctx context.Context, uid int64, name string) (string, error) {
					queries++
					if uid != 101 || name != "game" {
						t.Fatalf("定位目标=%d/%s", uid, name)
					}
					return tc.owner, tc.locateErr
				},
				bindNodeFn: func(context.Context, int64, string, string) error {
					t.Fatal("路由恢复不能写权威绑定")
					return nil
				},
				unbindNodeFn: func(context.Context, int64, string, string) error {
					t.Fatal("路由恢复不能删除权威绑定")
					return nil
				},
			}
			l := NewNodeLinker(context.Background(), opts)
			t.Cleanup(func() {
				if err := l.Close(); err != nil {
					t.Error(err)
				}
			})
			instance := nodeService("b", addr, registry.Route{ID: 1, Stateful: true})
			instance.Alias = "game"
			l.dispatcher.ReplaceServices(instance)
			l.doStoreSource(101, "game", tc.cached)
			_, err := l.doRPC(context.Background(), 1, 101, func(context.Context, *node.Client) (bool, any, error) {
				sends++
				return false, nil, tc.sendErr
			})
			if !errors.Is(err, tc.wantErr) || queries != tc.queries || sends != tc.sends {
				t.Fatalf("err=%v 查询=%d 发送=%d，期望 %v/%d/%d", err, queries, sends, tc.wantErr, tc.queries, tc.sends)
			}
			if tc.kind == cluster.Node && bindings != 1 {
				t.Fatalf("Node 绑定关闭计数被改动: %d", bindings)
			}
		})
	}
}
