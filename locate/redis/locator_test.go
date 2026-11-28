package redis_test

import (
	"context"
	"crypto/rand"
	"os"
	"testing"

	"github.com/dobyte/due/locate/redis/v2"
	"github.com/dobyte/due/v2/utils/xuuid"
)

var locator = redis.NewLocator(
	redis.WithAddrs("127.0.0.1:6379"),
	redis.WithDB(13),
	redis.WithPrefix("due-locator-tests-"+rand.Text()),
)

func TestLocator_BindGate(t *testing.T) {
	ctx := context.Background()
	uid := int64(1)
	gid := xuuid.UUID()

	if err := locator.BindGate(ctx, uid, gid); err != nil {
		t.Fatal(err)
	}
}

func TestLocator_BindNode(t *testing.T) {
	ctx := context.Background()
	uid := int64(1)
	nid := xuuid.UUID()
	name := "node1"

	if err := locator.BindNode(ctx, uid, name, nid); err != nil {
		t.Fatal(err)
	}
}

func TestLocator_UnbindGate(t *testing.T) {
	ctx := context.Background()
	uid := int64(1)
	gid := xuuid.UUID()

	if err := locator.BindGate(ctx, uid, gid); err != nil {
		t.Fatal(err)
	}

	if err := locator.UnbindGate(ctx, uid, gid); err != nil {
		t.Fatal(err)
	}
}

func TestLocator_UnbindNode(t *testing.T) {
	ctx := context.Background()
	uid := int64(1)
	nid1 := xuuid.UUID()
	nid2 := xuuid.UUID()
	name1 := "node1"
	name2 := "node2"

	if err := locator.BindNode(ctx, uid, name1, nid1); err != nil {
		t.Fatal(err)
	}

	if err := locator.BindNode(ctx, uid, name2, nid2); err != nil {
		t.Fatal(err)
	}

	if err := locator.UnbindNode(ctx, uid, name2, nid2); err != nil {
		t.Fatal(err)
	}
}

// TestMain 只清理本测试随机命名空间内已知的绑定。
func TestMain(m *testing.M) {
	code := m.Run()
	ctx := context.Background()
	const key int64 = 1
	if gid, err := locator.LocateGate(ctx, key); err == nil && gid != "" {
		_ = locator.UnbindGate(ctx, key, gid)
	}
	if nodes, err := locator.LocateNodes(ctx, key); err == nil {
		for name, nid := range nodes {
			_ = locator.UnbindNode(ctx, key, name, nid)
		}
	}
	_ = locator.Close()
	os.Exit(code)
}
