package link

import (
	"context"
	"sync"
	"testing"

	"sync/atomic"
)

// 绑定计数的释放不改位置缓存，也不影响其他任务；迟到通知不能重新建立等待。
func TestNodeLinkerReleaseNodeBindings(t *testing.T) {
	var count atomic.Int64
	opts := baseLinkOptions()
	opts.ID = "owner"
	opts.WaitHandler = func() bool { count.Add(1); return true }
	opts.DoneHandler = func() bool {
		if count.Add(-1) < 0 {
			t.Error("绑定计数重复释放")
		}
		return true
	}
	l := NewNodeLinker(context.Background(), opts)
	t.Cleanup(func() { _ = l.Close() })
	l.doStoreSource(1, "game", "owner")
	l.doStoreSource(1, "game", "owner")
	l.doStoreSource(2, "game", "other")
	if count.Load() != 1 {
		t.Fatal("首次绑定计数", count.Load())
	}
	l.ReleaseNodeBindings()
	l.ReleaseNodeBindings()
	l.doDeleteSource(1, "game", "owner")
	l.doStoreSource(1, "game", "owner")
	if count.Load() != 0 {
		t.Fatal("释放后被通知重新增加计数", count.Load())
	}
	if nid, ok := l.doLoadSource(1, "game"); !ok || nid != "owner" {
		t.Fatal("释放不应清除位置缓存")
	}

	// 让通知、查询填充与释放在尚未释放的分片竞争，退出后计数必须归零。
	concurrent := NewNodeLinker(context.Background(), opts)
	t.Cleanup(func() { _ = concurrent.Close() })
	for i := range 32 {
		concurrent.doStoreSource(int64(i*sourceShardNum+3), "game", "owner")
	}
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			uid := int64(i*sourceShardNum + 3)
			concurrent.doStoreSource(uid, "game", "owner")
			concurrent.doDeleteSource(uid, "game", "owner")
			concurrent.ReleaseNodeBindings()
		}()
	}
	wg.Wait()
	if count.Load() != 0 {
		t.Fatal("并发释放后计数", count.Load())
	}
}
