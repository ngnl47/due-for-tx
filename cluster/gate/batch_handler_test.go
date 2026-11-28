package gate

import (
	"context"
	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
	"testing"
)

func TestBatchHandlerMixedOwnership(t *testing.T) {
	for _, operation := range []BatchOperation{BatchMulticast, BatchBroadcast, BatchPublish} {
		t.Run(string(operation), func(t *testing.T) {
			denied := errors.New("SID overflow")
			g := NewGate(WithBatchPushHandler(func(_ context.Context, r BatchPushRequest, candidates []BatchRecipient, b buffer.Buffer) (BatchPushResult, error) {
				if r.Operation != operation || len(candidates) != 2 || string(b.Bytes()) != "batch" {
					t.Fatal("委托未收到完整选择范围")
				}
				return BatchPushResult{HandledCIDs: []int64{17}}, denied
			}))
			g.state.Store(int32(cluster.Work))
			managed, plain := newGateConn(17, 1001), newGateConn(18, 1002)
			g.session.addConn(managed)
			g.session.addConn(plain)
			if err := g.session.subscribe(cluster.Conn, []int64{17, 18}, "news"); err != nil {
				t.Fatal(err)
			}
			p := &provider{gate: g}
			b := &pushBuffer{Buffer: buffer.NewBytes([]byte("batch"))}
			var total int64
			var err error
			switch operation {
			case BatchMulticast:
				total, err = p.Multicast(context.Background(), cluster.Conn, []int64{17, 18}, false, b)
			case BatchBroadcast:
				total, err = p.Broadcast(context.Background(), cluster.Conn, false, b)
			case BatchPublish:
				total, err = p.Publish(context.Background(), "news", false, b)
			}
			if total != 1 || err != nil || managed.pushed.Load() != 0 || plain.pushed.Load() != 1 || b.releases != 1 {
				t.Fatalf("total=%d err=%v managed=%d plain=%d releases=%d", total, err, managed.pushed.Load(), plain.pushed.Load(), b.releases)
			}
		})
	}
}

func TestBatchHandlerOfflineAndRejected(t *testing.T) {
	for _, accepted := range []int64{0, 1} {
		denied := errors.New("SID ended")
		g := NewGate(WithBatchPushHandler(func(context.Context, BatchPushRequest, []BatchRecipient, buffer.Buffer) (BatchPushResult, error) {
			return BatchPushResult{Accepted: accepted, HandledCIDs: []int64{17}}, denied
		}))
		g.state.Store(int32(cluster.Work))
		c := newGateConn(17, 1001)
		g.session.addConn(c)
		b := &pushBuffer{Buffer: buffer.NewBytes([]byte("batch"))}
		total, err := (&provider{gate: g}).Broadcast(context.Background(), cluster.Conn, false, b)
		if total != accepted || (accepted == 0 && !errors.Is(err, denied)) || (accepted > 0 && err != nil) || c.pushed.Load() != 0 || b.releases != 1 {
			t.Fatalf("total=%d err=%v raw=%d release=%d", total, err, c.pushed.Load(), b.releases)
		}
	}
}

func TestSubscriptionHandlerMixedAndLate(t *testing.T) {
	denied := errors.New("old CID")
	g := NewGate(WithSubscriptionHandler(func(_ context.Context, r SubscriptionRequest) ([]int64, error) {
		if r.Channel != "news" || r.Kind != cluster.Conn {
			t.Fatal("参数改变")
		}
		return []int64{17}, denied
	}))
	g.state.Store(int32(cluster.Work))
	managed, plain := newGateConn(17, 1001), newGateConn(18, 1002)
	g.session.addConn(managed)
	g.session.addConn(plain)
	p := &provider{gate: g}
	if err := p.Subscribe(context.Background(), cluster.Conn, []int64{17, 18}, "news"); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	if _, ok := managed.Attr().Get("news"); ok {
		t.Fatal("拒绝后回退原生订阅")
	}
	if _, ok := plain.Attr().Get("news"); !ok {
		t.Fatal("未托管订阅遗漏")
	}
	if err := p.Unsubscribe(context.Background(), cluster.Conn, []int64{17, 18}, "news"); !errors.Is(err, denied) {
		t.Fatal(err)
	}
	if _, ok := plain.Attr().Get("news"); ok {
		t.Fatal("未托管退订遗漏")
	}
}
