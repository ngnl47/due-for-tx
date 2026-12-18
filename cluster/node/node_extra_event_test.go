package node

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
)

// newWorkingEvent creates a node in the work state together with an event context bound to it.
func newWorkingEvent(t *testing.T, opts ...Option) (*Node, *event) {
	t.Helper()

	n := newTestNode(t, opts...)
	setWorking(n)

	e := n.evtPool.Get().(*event)
	e.ctx = context.Background()

	return n, e
}

// TestEventGetters verifies the event accessors.
func TestEventGetters(t *testing.T) {
	e := &event{gid: "gate-1", cid: 11, uid: 22, event: cluster.Connect}

	if e.GID() != "gate-1" || e.NID() != "" || e.CID() != 11 || e.UID() != 22 {
		t.Fatalf("unexpected getters: %+v", e)
	}
	if e.Seq() != 0 || e.Route() != 0 {
		t.Fatalf("event seq/route should be zero, got %d/%d", e.Seq(), e.Route())
	}
	if e.Event() != cluster.Connect {
		t.Fatalf("unexpected event: %v", e.Event())
	}
	if e.Kind() != Event {
		t.Fatalf("expect event kind, got %v", e.Kind())
	}
}

// TestEventParseAndResponse verifies the unsupported operations of an event.
func TestEventParseAndResponse(t *testing.T) {
	e := &event{}

	if err := e.Parse(struct{}{}); !errors.Is(err, errors.ErrIllegalOperation) {
		t.Fatalf("expect ErrIllegalOperation, got %v", err)
	}
	if err := e.Response("payload"); !errors.Is(err, errors.ErrIllegalOperation) {
		t.Fatalf("expect ErrIllegalOperation, got %v", err)
	}
}

// TestEventDeferAndCancel verifies the defer call stack of an event.
func TestEventDeferAndCancel(t *testing.T) {
	e := &event{}

	var order []int
	e.Defer(func() { order = append(order, 1) })
	e.Defer(func() { order = append(order, 2) })
	e.Defer(func() { order = append(order, 3) }, true)

	e.execDefer()

	if len(order) != 3 || order[0] != 2 || order[1] != 1 || order[2] != 3 {
		t.Fatalf("unexpected defer order: %v", order)
	}

	var called atomic.Int32
	e2 := &event{}
	e2.Defer(func() { called.Add(1) })
	e2.Cancel()
	e2.execDefer()

	if called.Load() != 0 {
		t.Fatal("cancelled defer should not run")
	}
}

// TestEventClone verifies cloning an event context.
func TestEventClone(t *testing.T) {
	n, e := newWorkingEvent(t)
	e.gid = "gate-1"
	e.cid = 5
	e.uid = 6
	e.event = cluster.Reconnect

	act := &Actor{}
	e.actor = act

	c := e.Clone().(*event)
	if c.gid != "gate-1" || c.cid != 5 || c.uid != 6 || c.event != cluster.Reconnect {
		t.Fatalf("unexpected clone: %+v", c)
	}
	if c.Actor() != act {
		t.Fatal("the actor should be carried over to the clone")
	}
	if c.ctx != e.ctx {
		t.Fatal("the context should be carried over to the clone")
	}

	_ = n
}

// TestEventTask verifies submitting an asynchronous event task.
func TestEventTask(t *testing.T) {
	t.Run("working node", func(t *testing.T) {
		_, e := newWorkingEvent(t)

		done := make(chan struct{})
		e.Task(func(ctx Context) { close(done) })

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("task should be executed")
		}
	})

	t.Run("shut node", func(t *testing.T) {
		n := newTestNode(t)
		e := n.evtPool.Get().(*event)

		var called atomic.Int32
		e.Task(func(ctx Context) { called.Add(1) })

		time.Sleep(50 * time.Millisecond)
		if called.Load() != 0 {
			t.Fatal("task on a shut node should not run")
		}
	})
}

// TestEventNext verifies dispatching an event with no schedulable actors.
func TestEventNext(t *testing.T) {
	_, e := newWorkingEvent(t)

	if err := e.Next(); err != nil {
		t.Fatalf("next should succeed with no actors, got %v", err)
	}
}

// TestEventProxyAndContext verifies the proxy and context helpers.
func TestEventProxyAndContext(t *testing.T) {
	n, e := newWorkingEvent(t)

	if e.Proxy() != n.proxy {
		t.Fatal("proxy mismatch")
	}
	if e.Context() != e.ctx {
		t.Fatal("context mismatch")
	}

	type key struct{}
	e.SetValue(key{}, "v")
	if got := e.GetValue(key{}); got != "v" {
		t.Fatalf("expect value v, got %v", got)
	}
}

// TestEventBindGate verifies the gateway binding paths of an event.
func TestEventBindGate(t *testing.T) {
	t.Run("explicit uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		e.gid = "gate-1"
		e.cid = 1

		if err := e.BindGate(100); err == nil {
			t.Fatal("expect a binding error")
		}
	})

	t.Run("current uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		e.uid = 100

		if err := e.BindGate(); err == nil {
			t.Fatal("expect a binding error")
		}
	})

	t.Run("missing uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		if err := e.BindGate(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})

	t.Run("unbind explicit uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		if err := e.UnbindGate(100); err == nil {
			t.Fatal("expect an unbinding error")
		}
	})

	t.Run("unbind current uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		e.uid = 100
		if err := e.UnbindGate(); err == nil {
			t.Fatal("expect an unbinding error")
		}
	})

	t.Run("unbind missing uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		if err := e.UnbindGate(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})
}

// TestEventBindNode verifies the node binding paths of an event.
func TestEventBindNode(t *testing.T) {
	t.Run("explicit uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		if err := e.BindNode(100); err != nil {
			t.Fatalf("bind node failed: %v", err)
		}
	})

	t.Run("current uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		e.uid = 100
		if err := e.BindNode(); err != nil {
			t.Fatalf("bind node failed: %v", err)
		}
	})

	t.Run("missing uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		if err := e.BindNode(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})

	t.Run("unbind explicit uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		if err := e.UnbindNode(100); err != nil {
			t.Fatalf("unbind node failed: %v", err)
		}
	})

	t.Run("unbind current uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		e.uid = 100
		if err := e.UnbindNode(); err != nil {
			t.Fatalf("unbind node failed: %v", err)
		}
	})

	t.Run("unbind missing uid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		if err := e.UnbindNode(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})
}

// TestEventSubscribe verifies the subscribe and unsubscribe paths of an event.
func TestEventSubscribe(t *testing.T) {
	t.Run("user targets", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		e.gid = "gate-1"

		_ = e.Subscribe("ch", 1, 2)
		_ = e.Unsubscribe("ch", 1, 2)
	})

	t.Run("conn target", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		e.gid = "gate-1"
		e.cid = 3

		_ = e.Subscribe("ch")
		_ = e.Unsubscribe("ch")
	})

	t.Run("missing gid", func(t *testing.T) {
		_, e := newWorkingEvent(t)

		if err := e.Subscribe("ch"); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
		if err := e.Unsubscribe("ch"); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})
}

// Node 层的函数任务、定时器仍通过 Proxy 提交。
func TestEventInvoke(t *testing.T) {
	t.Run("global", func(t *testing.T) {
		_, e := newWorkingEvent(t)

		if err := e.Proxy().Invoke(func() {}); err != nil {
			t.Fatalf("invoke failed: %v", err)
		}
	})

}

// TestEventAfterFunc verifies the delayed call helpers of an event.
func TestEventAfterFunc(t *testing.T) {
	t.Run("global", func(t *testing.T) {
		_, e := newWorkingEvent(t)

		done := make(chan struct{})
		if _, err := e.Proxy().AfterFunc(10*time.Millisecond, func() { close(done) }); err != nil {
			t.Fatalf("after func failed: %v", err)
		}

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("after func should run")
		}

		if _, err := e.Proxy().AfterInvoke(time.Millisecond, func() {}); err != nil {
			t.Fatalf("after invoke failed: %v", err)
		}
	})

}

// TestEventGetIP verifies the client IP helper of an event.
func TestEventGetIP(t *testing.T) {
	t.Run("missing gid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		if _, err := e.GetIP(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})

	t.Run("with gid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		e.gid = "gate-1"

		if _, err := e.GetIP(); err == nil {
			t.Fatal("expect an error without a gate endpoint")
		}
	})
}

// TestEventDeliver verifies the deliver helper of an event.
func TestEventDeliver(t *testing.T) {
	_, e := newWorkingEvent(t)

	if err := e.Deliver(&cluster.DeliverArgs{NID: "other", Message: &cluster.Message{Route: 1}}); err == nil {
		t.Fatal("expect an error without a node endpoint")
	}
}

// TestEventReply verifies the reply paths of an event.
func TestEventReply(t *testing.T) {
	t.Run("user target", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		e.gid = "gate-1"
		e.uid = 100

		if err := e.Reply(&cluster.Message{Route: 1}); err == nil {
			t.Fatal("expect an error without a gate endpoint")
		}
	})

	t.Run("conn target", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		e.gid = "gate-1"
		e.cid = 1

		if err := e.Reply(&cluster.Message{Route: 1}); err == nil {
			t.Fatal("expect an error without a gate endpoint")
		}
	})
}

// TestEventDisconnect verifies the disconnect helper of an event.
func TestEventDisconnect(t *testing.T) {
	t.Run("missing gid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		if err := e.Disconnect(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})

	t.Run("with gid", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		e.gid = "gate-1"

		if err := e.Disconnect(true); err == nil {
			t.Fatal("expect an error without a gate endpoint")
		}
	})
}

// TestEventNewMeshClient verifies the mesh client helper of an event.
func TestEventNewMeshClient(t *testing.T) {
	t.Run("missing transporter", func(t *testing.T) {
		_, e := newWorkingEvent(t)
		if _, err := e.NewMeshClient("direct://127.0.0.1:1"); !errors.Is(err, errors.ErrMissingTransporter) {
			t.Fatalf("expect ErrMissingTransporter, got %v", err)
		}
	})

	t.Run("with transporter", func(t *testing.T) {
		_, e := newWorkingEvent(t, WithTransporter(&stubTransporter{}))
		if _, err := e.NewMeshClient("direct://127.0.0.1:1"); err == nil {
			t.Fatal("expect an error from the stubbed transporter")
		}
	})
}

// 事件按订阅者投递副本。与请求转交不同，Trigger 必须继续持有并结算原事件。
func TestEventBroadcastOwnership(t *testing.T) {
	var (
		n         = newTestNode(t)
		original  Context
		completed bool
		received  = make(chan bool, 1)
	)
	n.trigger.addEventHandler(cluster.Connect, func(ctx Context) {
		original = ctx
		ctx.Defer(func() { completed = true })
		if err := ctx.Next(); err != nil {
			t.Fatal(err)
		}
	})
	k := testKind(t, n, "room", 1, ignoreMessage)
	if err := k.AddEventHandler(cluster.Connect, func(ctx Context) {
		ok := ctx != original && ctx.UID() == 7 && ctx.Actor().ID() == 1
		ctx.Defer(func() { received <- ok })
	}); err != nil {
		t.Fatal(err)
	}
	setWorking(n)
	testActor(t, k, 1)
	if err := n.trigger.trigger(cluster.Connect, "gate", 1, 7); err != nil {
		t.Fatal(err)
	}
	n.trigger.handle(<-n.trigger.receive())
	if !waitActorReplyRegression(t, received) || !completed {
		t.Fatal("原事件和副本未独立完成")
	}
}

// TestEventRelease verifies releasing an event.
func TestEventRelease(t *testing.T) {
	n := newTestNode(t)

	e := &event{node: n, ctx: context.Background(), gid: "gate-1", cid: 1, uid: 2, event: cluster.Connect}
	e.enterActor(&Actor{})
	e.Defer(func() {})
	e.release()

	if e.gid != "" || e.cid != 0 || e.uid != 0 || e.event != 0 || e.chain != nil || e.Actor() != nil {
		t.Fatalf("event should be fully reset: %+v", e)
	}
	if e.ctx != context.Background() {
		t.Fatal("context should be reset to background")
	}
}

// TestEventInvokeOnShutNode verifies the invoke and delayed helpers on a shut node.
func TestEventInvokeOnShutNode(t *testing.T) {
	n := newTestNode(t)
	e := n.evtPool.Get().(*event)

	if err := e.Proxy().Invoke(func() {}); !errors.Is(err, errors.ErrNodeShutdown) {
		t.Fatalf("expect ErrNodeShutdown, got %v", err)
	}
	if _, err := e.Proxy().AfterFunc(time.Millisecond, func() {}); !errors.Is(err, errors.ErrNodeShutdown) {
		t.Fatalf("expect ErrNodeShutdown, got %v", err)
	}
	if _, err := e.Proxy().AfterInvoke(time.Millisecond, func() {}); !errors.Is(err, errors.ErrNodeShutdown) {
		t.Fatalf("expect ErrNodeShutdown, got %v", err)
	}
}
