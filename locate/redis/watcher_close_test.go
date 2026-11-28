package redis_test

import (
	"context"
	"crypto/rand"
	"strings"
	"testing"
	"time"

	locatorredis "github.com/dobyte/due/locate/redis/v2"
	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
	"github.com/redis/go-redis/v9"
)

func TestLocatorWatchClose(t *testing.T) {
	for _, mode := range []string{"locator", "last-watcher", "after-reconnect"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			name := "due-watch-close-" + rand.Text()
			client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379", DB: 13, ClientName: name})
			t.Cleanup(func() { _ = client.Close() })
			l := locatorredis.NewLocator(locatorredis.WithClient(client), locatorredis.WithPrefix(name))
			w, err := l.Watch(ctx, cluster.Node.String())
			if err != nil {
				t.Fatal(err)
			}
			// 等待服务端确认订阅存在，关闭不能依赖下一条业务消息唤醒 Receive。
			id := waitWatchSubscription(t, ctx, client, name, "")
			if mode == "after-reconnect" {
				// 只中断本用例的连接，验证替换订阅后仍然能取消阻塞读取。
				if err := client.Do(ctx, "CLIENT", "KILL", "ID", id).Err(); err != nil {
					t.Fatal(err)
				}
				waitWatchSubscription(t, ctx, client, name, id)
			}

			closeWatch := l.Close
			if mode == "last-watcher" {
				other, err := l.Watch(ctx, cluster.Node.String())
				if err != nil {
					t.Fatal(err)
				}
				if err := w.Stop(); err != nil {
					t.Fatal(err)
				}
				// 同组仍有观察方时，订阅应保持原连接。
				if got := waitWatchSubscription(t, ctx, client, name, ""); got != id {
					t.Fatalf("首个 Watch 停止后共享订阅被替换: %s -> %s", id, got)
				}
				w = other
				closeWatch = w.Stop
			}
			done := make(chan error, 1)
			go func() { done <- closeWatch() }()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("关闭仍等待无消息的 Redis 订阅读取")
			}
			if _, err := w.Next(); !errors.Is(err, errors.ErrWatcherStopped) {
				t.Fatalf("关闭后 Next 未返回停止: %v", err)
			}
			if mode == "last-watcher" {
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// waitWatchSubscription 只查当前用例命名的 PubSub 连接，不影响其他 Redis 使用方。
func waitWatchSubscription(t *testing.T, ctx context.Context, client *redis.Client, name, previous string) string {
	t.Helper()
	for {
		list, err := client.Do(ctx, "CLIENT", "LIST", "TYPE", "PUBSUB").Text()
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(list, "\n") {
			var id, clientName string
			for _, field := range strings.Fields(line) {
				key, value, _ := strings.Cut(field, "=")
				switch key {
				case "id":
					id = value
				case "name":
					clientName = value
				}
			}
			if clientName == name && id != previous {
				return id
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("未找到期望的 Redis 订阅连接", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}
