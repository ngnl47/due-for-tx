package node

import (
	"testing"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
)

func TestProxyReleaseNodeBindings(t *testing.T) {
	n, locator, _ := stubNode(t)
	setWorking(n)
	if err := n.Proxy().ReleaseNodeBindings(); !errors.Is(err, errors.ErrIllegalOperation) {
		t.Fatal("运行期间应拒绝释放", err)
	}
	if err := n.Proxy().BindNode(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if !n.doAddWait() {
		t.Fatal("未登记独立任务")
	}
	n.state.Store(int32(cluster.Hang))
	if err := n.Proxy().ReleaseNodeBindings(); err != nil {
		t.Fatal(err)
	}
	if err := n.Proxy().ReleaseNodeBindings(); err != nil {
		t.Fatal(err)
	}
	if n.counter.Load() != 1 || n.getState() != cluster.Hang {
		t.Fatal("释放影响在途任务", n.counter.Load())
	}
	if err := n.Proxy().BindNode(t.Context(), 2); err != nil {
		t.Fatal(err)
	}
	if n.counter.Load() != 1 {
		t.Fatal("迟到绑定重新阻塞关闭")
	}
	if locator.unbindNodeCount != 0 {
		t.Fatal("释放不应删除远端绑定")
	}
	n.doDoneWait()
	select {
	case <-n.done:
	default:
		t.Fatal("最后一个任务完成后仍未结束")
	}
	if err := n.Proxy().ReleaseNodeBindings(); err != nil {
		t.Fatal(err)
	}
}
