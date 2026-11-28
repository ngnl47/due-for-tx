package drpc

import (
	"context"
	"testing"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/internal/transporter/internal/protocol"
)

type closeContractBuffer struct {
	buffer.Buffer
	releases int
}

func (b *closeContractBuffer) Release() { b.releases++; b.Buffer.Release() }

// 不启动 writer，确定性重现“Push 已成功、事件尚在本地发送队列”的合法时刻。
// Close 释放尚未写出的消息；它不是 Flush，也没有远端确认。
func TestClientCloseDiscardsAcceptedUnwrittenTrigger(t *testing.T) {
	cli, conn := newIdleClientConn()
	conn.state.Store(connOpened)
	cli.conns = []*ClientConn{conn}
	defer cli.Close()
	event := &closeContractBuffer{Buffer: protocol.EncodeTriggerReq(0, cluster.Disconnect, 1, 100)}
	if err := cli.Push(context.Background(), event, 1); err != nil {
		t.Fatal(err)
	}
	if event.releases != 0 {
		t.Fatal("入队成功前释放了消息")
	}
	if err := cli.Close(); err != nil {
		t.Fatal(err)
	}
	if event.releases != 1 {
		t.Fatalf("未写出的消息释放次数=%d", event.releases)
	}
	if _, ok := <-conn.queue.Read(); ok {
		t.Fatal("关闭后仍有未释放队列")
	}
	late := &closeContractBuffer{Buffer: protocol.EncodeTriggerReq(0, cluster.Disconnect, 2, 200)}
	if err := cli.Push(context.Background(), late, 2); !errors.Is(err, errors.ErrClientClosed) {
		t.Fatalf("关闭后仍可投递: %v", err)
	}
	if late.releases != 1 {
		t.Fatal("拒绝的消息没有释放")
	}
}
