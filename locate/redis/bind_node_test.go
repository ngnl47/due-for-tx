package redis_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"sync"
	"testing"
	"time"

	locatorredis "github.com/dobyte/due/locate/redis/v2"
	"github.com/redis/go-redis/v9"
)

func TestBindNodeIfAbsent(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	prefix := "due-bind-probe-" + rand.Text()
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379", DB: 13})
	t.Cleanup(func() { _ = client.Close() })
	key := fmt.Sprintf("%s:locate:user:99:node", prefix)
	t.Cleanup(func() {
		if err := client.Del(context.Background(), key).Err(); err != nil {
			t.Error(err)
		}
	})
	const callers = 16
	start := make(chan struct{})
	results := make(chan string, callers)
	var wg sync.WaitGroup
	for i := range callers {
		// 各调用方独立 Locator；只有 Redis 用户绑定是共享状态。
		l := locatorredis.NewLocator(locatorredis.WithClient(client), locatorredis.WithPrefix(prefix))
		t.Cleanup(func() { _ = l.Close() })
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			owner, err := l.BindNodeIfAbsent(ctx, 99, "game", fmt.Sprintf("game-%d", i%2))
			if err != nil {
				t.Error(err)
			}
			results <- owner
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	owner, err := client.HGet(ctx, key, "game").Result()
	if err != nil {
		t.Fatal(err)
	}
	for got := range results {
		if got != owner || got == "" {
			t.Fatalf("首次竞争返回不同宿主: got=%q owner=%q", got, owner)
		}
	}
	l := locatorredis.NewLocator(locatorredis.WithClient(client), locatorredis.WithPrefix(prefix))
	defer l.Close()
	got, err := l.LocateNode(ctx, 99, "game")
	if err != nil || got != owner {
		t.Fatalf("原生 LocateNode 未读到胜出绑定: %q %v", got, err)
	}
	// 新方法不能改变已有 BindNode 的显式覆盖契约。
	if err := l.BindNode(ctx, 99, "game", "replacement"); err != nil {
		t.Fatal(err)
	}
	got, err = l.BindNodeIfAbsent(ctx, 99, "game", "loser")
	if err != nil || got != "replacement" {
		t.Fatalf("已有绑定被覆盖: %q %v", got, err)
	}
}
