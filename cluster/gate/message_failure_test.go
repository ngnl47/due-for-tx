package gate

import (
	"context"
	"testing"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/packet"
)

func TestGateMessageFailures(t *testing.T) {
	counts := make(map[cluster.MessageFailure]int)
	g := NewGate(WithLocator(newGateLocator()), WithRegistry(&gateRegistry{}), WithMessageFailureHandler(func(f cluster.MessageFailure) { counts[f]++ }))
	c := newGateConn(1, 1)
	drop := func() {
		b := &pushBuffer{Buffer: buffer.NewBytes([]byte{1})}
		g.proxy.deliver(t.Context(), c, 0, 0, b)
		if b.releases != 1 {
			t.Fatalf("丢弃帧释放次数 %d", b.releases)
		}
	}
	drop()
	g.state.Store(int32(cluster.Work))
	drop()
	for range 3 {
		b, err := packet.PackMessage(1, 1, []byte("payload"))
		if err != nil {
			t.Fatal(err)
		}
		g.proxy.deliver(t.Context(), c, 0, 0, b)
	}
	if counts[cluster.MessageShutdown] != 1 || counts[cluster.MessageUnpack] != 1 || counts[cluster.MessageRoute] != 3 || len(counts) != 3 {
		t.Fatalf("本地失败次数错误 %v", counts)
	}
}

// 委托和原生收件人同时失败也只观察一次部分失败。全失败仍返回错误。
func TestGateBatchFailureOnce(t *testing.T) {
	counts := make(map[cluster.MessageFailure]int)
	g := NewGate(WithMessageFailureHandler(func(f cluster.MessageFailure) {
		counts[f]++
	}), WithBatchPushHandler(func(context.Context, BatchPushRequest, []BatchRecipient, buffer.Buffer) (BatchPushResult, error) {
		return BatchPushResult{HandledCIDs: []int64{1}}, context.Canceled
	}))
	g.state.Store(int32(cluster.Work))
	bad := newStubConn(2)
	bad.pushErr = context.DeadlineExceeded
	g.session.addConn(newStubConn(1))
	g.session.addConn(bad)
	p := &provider{gate: g}
	push := func() (int64, error) {
		return p.Broadcast(t.Context(), cluster.Conn, false, buffer.NewBytes([]byte("batch")))
	}
	if n, err := push(); n != 0 || err == nil || counts[cluster.MessageBatch] != 1 || len(counts) != 1 {
		t.Fatalf("全失败返回 %d %v，失败计数 %v", n, err, counts)
	}
	g.session.addConn(newStubConn(3))
	if n, err := push(); n != 1 || err != nil || counts[cluster.MessagePartial] != 1 || counts[cluster.MessageBatch] != 1 || len(counts) != 2 {
		t.Fatalf("部分失败返回 %d %v，失败计数 %v", n, err, counts)
	}
}
