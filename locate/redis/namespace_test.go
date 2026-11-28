package redis

import (
	"context"
	"crypto/rand"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/locate"
	"github.com/redis/go-redis/v9"
)

func TestNamespaceBindings(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379", DB: 13})
	t.Cleanup(func() { _ = client.Close() })
	prefix := "due-namespace-test-" + rand.Text()
	const uid int64 = math.MaxInt64
	locators := []*Locator{
		NewLocator(WithClient(client), WithPrefix(prefix+"-user")),
		NewLocator(WithClient(client), WithPrefix(prefix+"-server")),
	}
	for i, l := range locators {
		t.Cleanup(func() { _ = l.Close() })
		t.Cleanup(func() {
			if err := client.Del(context.Background(),
				fmt.Sprintf("%s:locate:user:%d:gate", l.opts.prefix, uid),
				fmt.Sprintf("%s:locate:user:%d:node", l.opts.prefix, uid)).Err(); err != nil {
				t.Error(err)
			}
		})
		if err := l.BindGate(ctx, uid, fmt.Sprintf("gate-%d", i)); err != nil {
			t.Fatal(err)
		}
		if _, err := l.BindNodeIfAbsent(ctx, uid, "game", fmt.Sprintf("game-%d", i)); err != nil {
			t.Fatal(err)
		}
		if err := l.BindNode(ctx, uid, "room", fmt.Sprintf("room-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	for i, l := range locators {
		if got, err := l.LocateGate(ctx, uid); err != nil || got != fmt.Sprintf("gate-%d", i) {
			t.Fatalf("Gate: %q %v", got, err)
		}
		if got, err := l.BindNodeIfAbsent(ctx, uid, "game", "loser"); err != nil || got != fmt.Sprintf("game-%d", i) {
			t.Fatalf("首次绑定: %q %v", got, err)
		}
		if got, err := l.LocateNodes(ctx, uid); err != nil || len(got) != 2 || got["room"] != fmt.Sprintf("room-%d", i) {
			t.Fatalf("服务隔离: %v %v", got, err)
		}
		if err := l.UnbindGate(ctx, uid, "wrong-owner"); err != nil {
			t.Fatal(err)
		}
		if err := l.UnbindNode(ctx, uid, "game", "wrong-owner"); err != nil {
			t.Fatal(err)
		}
		if got, _ := l.LocateGate(ctx, uid); got != fmt.Sprintf("gate-%d", i) {
			t.Fatal("错误 owner 删除 Gate 绑定")
		}
		if got, _ := l.LocateNode(ctx, uid, "game"); got != fmt.Sprintf("game-%d", i) {
			t.Fatal("错误 owner 删除 Node 绑定")
		}
		if err := l.UnbindGate(ctx, uid, fmt.Sprintf("gate-%d", i)); err != nil {
			t.Fatal(err)
		}
		if err := l.UnbindNode(ctx, uid, "game", fmt.Sprintf("game-%d", i)); err != nil {
			t.Fatal(err)
		}
		if got, err := l.LocateGate(ctx, uid); err != nil || got != "" {
			t.Fatalf("Gate 摘除: %q %v", got, err)
		}
		if got, err := l.LocateNodes(ctx, uid); err != nil || len(got) != 1 {
			t.Fatalf("Node 摘除: %v %v", got, err)
		}
	}
}

func TestUIDEventRoundTrip(t *testing.T) {
	want := locate.Event{UID: math.MaxInt64, Type: locate.BindNode, InsID: "node-1", InsKind: "node", InsName: "game"}
	data, err := marshal(&want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := unmarshal([]byte(data))
	if err != nil || *got != want {
		t.Fatalf("event = %+v, %v", got, err)
	}
}

func TestUIDWatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379", DB: 13})
	t.Cleanup(func() { _ = client.Close() })
	prefix := "due-uid-watch-" + rand.Text()
	l := NewLocator(WithClient(client), WithPrefix(prefix), WithDB(13))
	t.Cleanup(func() { _ = l.Close() })
	const uid int64 = math.MaxInt64
	t.Cleanup(func() {
		if err := client.Del(context.Background(), fmt.Sprintf(userGateKey, prefix, uid), fmt.Sprintf(userNodeKey, prefix, uid)).Err(); err != nil {
			t.Error(err)
		}
	})
	w, err := l.Watch(ctx, cluster.Gate.String(), cluster.Node.String())
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	events := make(chan *locate.Event, 4)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			batch, err := w.Next()
			if err != nil {
				return
			}
			for _, event := range batch {
				events <- event
			}
		}
	}()
	// 同时等 Next 就绪和 Redis 确认订阅，避免把订阅启动竞争误判成事件丢失。
	channels := []string{fmt.Sprintf(clusterEventKey, prefix, 13, "gate"), fmt.Sprintf(clusterEventKey, prefix, 13, "node")}
	for {
		counts, err := client.PubSubNumSub(ctx, channels...).Result()
		if err != nil {
			t.Fatal(err)
		}
		local := w.(*watcher)
		local.rw.RLock()
		running := local.state == stateRunning
		local.rw.RUnlock()
		if running && counts[channels[0]] == 1 && counts[channels[1]] == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	steps := []struct {
		typ            locate.EventType
		run            func() error
		id, kind, name string
	}{
		{locate.BindGate, func() error { return l.BindGate(ctx, uid, "gate-a") }, "gate-a", "gate", ""},
		{locate.BindNode, func() error { _, err := l.BindNodeIfAbsent(ctx, uid, "game", "node-a"); return err }, "node-a", "node", "game"},
		{locate.UnbindGate, func() error { return l.UnbindGate(ctx, uid, "gate-a") }, "gate-a", "gate", ""},
		{locate.UnbindNode, func() error { return l.UnbindNode(ctx, uid, "game", "node-a") }, "node-a", "node", "game"},
	}
	for _, step := range steps {
		if err := step.run(); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-events:
			want := locate.Event{UID: uid, Type: step.typ, InsID: step.id, InsKind: step.kind, InsName: step.name}
			if *got != want {
				t.Fatalf("事件 = %+v，期望 %+v", got, want)
			}
		case <-ctx.Done():
			t.Fatal("未收到绑定事件", ctx.Err())
		}
	}
	if err := w.Stop(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("Next 未退出", ctx.Err())
	}
}
