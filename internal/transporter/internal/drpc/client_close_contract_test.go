package drpc

import (
	"context"
	"testing"
	"testing/synctest"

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

// 不允许依靠写者再次取帧才能关闭满载连接。
func TestCloseWakesFullQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cli := &Client{opts: &ClientOptions{WriteQueueSize: 128}}
		c := newClientConn(cli)
		c.state.Store(connOpened)
		cli.conns = []*ClientConn{c}
		frames := make([]closeContractBuffer, cap(c.queue.Read())+1)
		for i := range frames {
			frames[i].Buffer = protocol.EncodeTriggerReq(0, cluster.Disconnect, 1, 100)
			if i < len(frames)-1 {
				if err := cli.Push(t.Context(), &frames[i]); err != nil {
					t.Fatal(err)
				}
			}
		}
		pending := make(chan error, 1)
		go func() { pending <- cli.Push(t.Context(), &frames[len(frames)-1]) }()
		synctest.Wait()
		if err := cli.Close(); err != nil {
			t.Fatal(err)
		}
		if <-pending == nil {
			t.Error("关闭后仍报告入队成功")
		}
		for i := range frames {
			if frames[i].releases != 1 {
				t.Fatalf("帧 %d 释放 %d 次", i, frames[i].releases)
			}
		}
	})
}
