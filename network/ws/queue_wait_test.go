package ws

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/core/queue"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/network"
)

// 验证原生 Push 的准入超时不自行关闭连接；未接纳缓冲仍由调用方释放。
func TestNativePushQueueTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const timeout = 100 * time.Millisecond
		c := &serverConn{queue: queue.NewQueue[buffer.Buffer](1, timeout), connMgr: &serverConnMgr{server: &server{opts: &serverOptions{}}}}
		c.state.Store(int32(network.ConnOpened))
		first := buffer.NewBytes([]byte("first"))
		if err := c.Push(first); err != nil {
			t.Fatal(err)
		}
		second := buffer.NewBytes([]byte("second"))
		start := time.Now()
		err := c.Push(second)
		second.Release()
		if err != errors.ErrWriteTimeout || time.Since(start) != timeout || c.State() != network.ConnOpened {
			t.Fatalf("err=%v elapsed=%s state=%v", err, time.Since(start), c.State())
		}
		(<-c.queue.Read()).Release()
		last := buffer.NewBytes([]byte("last"))
		if err := c.Push(last); err != nil {
			t.Fatal(err)
		}
		(<-c.queue.Read()).Release()
	})
}
