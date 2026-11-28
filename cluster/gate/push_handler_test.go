package gate

import (
	"context"
	"testing"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
)

// 记录原缓冲释放次数，验证委托和原生路径不会漏释放或重复释放。
type pushBuffer struct {
	buffer.Buffer
	releases int
}

func (b *pushBuffer) Release() { b.releases++; b.Buffer.Release() }

func TestPushHandlerOwnership(t *testing.T) {
	denied := errors.New("mailbox ended")
	for _, tc := range []struct {
		name      string
		handled   bool
		err       error
		connected bool
	}{
		{"离线接纳", true, nil, false},
		{"在线接管不重复发送", true, nil, true},
		{"在线拒绝不回退", true, denied, true},
		{"错误不回退", false, denied, true},
		{"未托管原生发送", false, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			g := NewGate(WithPushHandler(func(ctx context.Context, kind cluster.Session, target int64, disconnect bool, b buffer.Buffer) (bool, error) {
				calls++
				if kind != cluster.Conn || target != 17 || !disconnect || string(b.Bytes()) != "response" {
					t.Fatal("委托参数或缓冲内容改变")
				}
				return tc.handled, tc.err
			}))
			g.state.Store(int32(cluster.Work))
			conn := newGateConn(17, 1001)
			if tc.connected {
				g.session.addConn(conn)
			}
			b := &pushBuffer{Buffer: buffer.NewBytes([]byte("response"))}
			err := (&provider{gate: g}).Push(context.Background(), cluster.Conn, 17, true, b)
			if !errors.Is(err, tc.err) || calls != 1 || b.releases != 1 {
				t.Fatalf("err=%v calls=%d releases=%d", err, calls, b.releases)
			}
			wantNative := !tc.handled && tc.err == nil
			if (conn.pushed.Load() == 1) != wantNative || conn.closed.Load() != wantNative {
				t.Fatal("原生发送/关闭没有遵循委托结果")
			}
		})
	}
}

func TestPushHandlerShutdown(t *testing.T) {
	g := NewGate(WithPushHandler(func(context.Context, cluster.Session, int64, bool, buffer.Buffer) (bool, error) {
		t.Fatal("已关闭 Gate 不应调用委托")
		return true, nil
	}))
	b := &pushBuffer{Buffer: buffer.NewBytes([]byte("response"))}
	err := (&provider{gate: g}).Push(context.Background(), cluster.Conn, 17, false, b)
	if !errors.Is(err, errors.ErrGateShutdown) || b.releases != 1 {
		t.Fatalf("err=%v releases=%d", err, b.releases)
	}
}
