package node

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
)

// newWorkingRequest creates a node in the work state together with a request context bound to it.
func newWorkingRequest(t *testing.T, opts ...Option) (*Node, *request) {
	t.Helper()

	n := newTestNode(t, opts...)
	setWorking(n)

	r := n.reqPool.Get().(*request)
	r.ctx = context.Background()

	return n, r
}

// TestRequestGetters verifies the request accessors.
func TestRequestGetters(t *testing.T) {
	r := &request{
		gid:   "gate-1",
		nid:   "node-2",
		cid:   11,
		uid:   22,
		seq:   33,
		route: 44,
	}

	if r.GID() != "gate-1" || r.NID() != "node-2" || r.CID() != 11 || r.UID() != 22 {
		t.Fatalf("unexpected getters: %+v", r)
	}
	if r.Seq() != 33 || r.Route() != 44 {
		t.Fatalf("unexpected seq/route: %d/%d", r.Seq(), r.Route())
	}
	if r.Event() != 0 {
		t.Fatalf("request event should be zero, got %v", r.Event())
	}
	if r.Kind() != Request {
		t.Fatalf("expect request kind, got %v", r.Kind())
	}
}

// TestRequestParse verifies the message parsing paths.
func TestRequestParse(t *testing.T) {
	type payload struct {
		A int `json:"a"`
	}

	t.Run("bytes", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.message = []byte(`{"a":1}`)

		var v payload
		if err := r.Parse(&v); err != nil {
			t.Fatalf("parse failed: %v", err)
		}
		if v.A != 1 {
			t.Fatalf("expect a=1, got %d", v.A)
		}
	})

	t.Run("empty bytes accepted", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.message = []byte{}

		v := payload{A: 1}
		if err := r.Parse(&v); err != nil {
			t.Fatalf("parse empty message failed: %v", err)
		}
		if v.A != 1 {
			t.Fatalf("expect the target to stay untouched, got a=%d", v.A)
		}
	})

	t.Run("buffer", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		buf := buffer.NewBytes([]byte(`{"a":2}`))
		r.message = buf

		var v payload
		if err := r.Parse(&v); err != nil {
			t.Fatalf("parse failed: %v", err)
		}
		if v.A != 2 {
			t.Fatalf("expect a=2, got %d", v.A)
		}
	})

	t.Run("copier fallback", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.message = payload{A: 3}

		var v payload
		if err := r.Parse(&v); err != nil {
			t.Fatalf("parse failed: %v", err)
		}
		if v.A != 3 {
			t.Fatalf("expect a=3, got %d", v.A)
		}
	})

	t.Run("encrypted", func(t *testing.T) {
		_, r := newWorkingRequest(t, WithEncryptor(&stubEncryptor{}))
		r.gid = "gate-1"
		r.message = []byte(`{"a":4}`)

		var v payload
		if err := r.Parse(&v); err != nil {
			t.Fatalf("parse failed: %v", err)
		}
		if v.A != 4 {
			t.Fatalf("expect a=4, got %d", v.A)
		}
		if string(r.plaintext) != `{"a":4}` {
			t.Fatalf("expect the plaintext to be cached, got %q", r.plaintext)
		}

		// A repeated parse reuses the cached plaintext instead of decrypting the message again.
		r.message = []byte("corrupted")
		v = payload{}
		if err := r.Parse(&v); err != nil {
			t.Fatalf("parse with the cached plaintext failed: %v", err)
		}
		if v.A != 4 {
			t.Fatalf("expect a=4 from the cached payload, got %d", v.A)
		}
	})

	t.Run("decrypt error", func(t *testing.T) {
		_, r := newWorkingRequest(t, WithEncryptor(&stubEncryptor{decryptErr: errStub}))
		r.gid = "gate-1"
		r.message = []byte(`{"a":4}`)

		var v payload
		if err := r.Parse(&v); !errors.Is(err, errStub) {
			t.Fatalf("expect the decrypt error, got %v", err)
		}
	})

	t.Run("unmarshal error", func(t *testing.T) {
		codec := newStubCodec()
		codec.unmarshalErr = errStub

		_, r := newWorkingRequest(t, WithCodec(codec))
		r.message = []byte(`{"a":4}`)

		var v payload
		if err := r.Parse(&v); !errors.Is(err, errStub) {
			t.Fatalf("expect the unmarshal error, got %v", err)
		}
	})
}

// errStub is a sentinel error used to verify error propagation.
var errStub = errors.New("stub error")

// TestRequestDeferAndCancel verifies the defer call chain.
func TestRequestDeferAndCancel(t *testing.T) {
	t.Run("head and tail", func(t *testing.T) {
		r := &request{}

		var order []int
		r.Defer(func() { order = append(order, 1) })
		r.Defer(func() { order = append(order, 2) })
		r.Defer(func() { order = append(order, 3) }, true)

		r.execDefer()

		if len(order) != 3 || order[0] != 2 || order[1] != 1 || order[2] != 3 {
			t.Fatalf("unexpected defer order: %v", order)
		}
	})

	t.Run("cancel", func(t *testing.T) {
		r := &request{}
		var called atomic.Int32
		r.Defer(func() { called.Add(1) })
		r.Cancel()
		r.execDefer()

		if called.Load() != 0 {
			t.Fatal("cancelled defer should not run")
		}
	})
}

// TestRequestCloneBasic verifies cloning a fully populated request.
func TestRequestCloneBasic(t *testing.T) {
	n, r := newWorkingRequest(t)
	r.gid = "gate-1"
	r.nid = "node-2"
	r.sender = &Actor{}
	r.cid = 5
	r.uid = 6
	r.seq = 7
	r.route = 8
	r.message = []byte("hello")
	r.plaintext = []byte("plain")

	act := &Actor{}
	r.actor = act

	c := r.Clone().(*request)
	if c.gid != "gate-1" || c.nid != "node-2" || c.sender != r.sender {
		t.Fatalf("unexpected clone ids: %+v", c)
	}
	if c.cid != 5 || c.uid != 6 || c.seq != 7 || c.route != 8 {
		t.Fatalf("unexpected clone numbers: %+v", c)
	}
	if c.Actor() != act {
		t.Fatal("the actor should be carried over to the clone")
	}
	if string(c.message.([]byte)) != "hello" {
		t.Fatalf("unexpected clone message: %v", c.message)
	}
	if string(c.plaintext) != "plain" {
		t.Fatalf("unexpected clone plaintext: %q", c.plaintext)
	}

	// The clone holds an independent copy of the plaintext, so mutating it leaves the original
	// request untouched.
	c.plaintext[0] = 'P'
	if string(r.plaintext) != "plain" {
		t.Fatalf("the original plaintext should not be shared with the clone: %q", r.plaintext)
	}

	_ = n
}

// TestRequestTask verifies submitting an asynchronous task.
func TestRequestTask(t *testing.T) {
	t.Run("working node", func(t *testing.T) {
		_, r := newWorkingRequest(t)

		done := make(chan struct{})
		r.Task(func(ctx Context) { close(done) })

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("task should be executed")
		}
	})

	t.Run("shut node", func(t *testing.T) {
		n := newTestNode(t)
		r := n.reqPool.Get().(*request)

		var called atomic.Int32
		r.Task(func(ctx Context) { called.Add(1) })

		time.Sleep(50 * time.Millisecond)
		if called.Load() != 0 {
			t.Fatal("task on a shut node should not run")
		}
	})
}

// TestRequestNext verifies the dispatch entry point error paths.
func TestRequestNext(t *testing.T) {
	t.Run("missing uid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		if err := r.Next(); !errors.Is(err, errors.ErrMissingDispatchStrategy) {
			t.Fatalf("expect ErrMissingDispatchStrategy, got %v", err)
		}
	})

	t.Run("unregistered route", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.uid = 1
		if err := r.Next(); !errors.Is(err, errors.ErrUnregisterRoute) {
			t.Fatalf("expect ErrUnregisterRoute, got %v", err)
		}
	})
}

// TestRequestProxyAndContext verifies the proxy and context helpers.
func TestRequestProxyAndContext(t *testing.T) {
	n, r := newWorkingRequest(t)

	if r.Proxy() != n.proxy {
		t.Fatal("proxy mismatch")
	}
	if r.Context() != r.ctx {
		t.Fatal("context mismatch")
	}

	type key struct{}
	r.SetValue(key{}, "v")
	if got := r.GetValue(key{}); got != "v" {
		t.Fatalf("expect value v, got %v", got)
	}
}

// TestRequestBindGate verifies the gateway binding paths.
func TestRequestBindGate(t *testing.T) {
	t.Run("explicit uid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.gid = "gate-1"
		r.cid = 1

		// No gate endpoint is registered, so the binding is reported as an error.
		if err := r.BindGate(100); err == nil {
			t.Fatal("expect a binding error")
		}
		if r.uid != 0 {
			t.Fatal("uid should not be updated on failure")
		}
	})

	t.Run("current uid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.uid = 100

		if err := r.BindGate(); err == nil {
			t.Fatal("expect a binding error")
		}
	})

	t.Run("missing uid", func(t *testing.T) {
		_, r := newWorkingRequest(t)

		if err := r.BindGate(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})
}

// TestRequestUnbindGate verifies the gateway unbinding paths.
func TestRequestUnbindGate(t *testing.T) {
	t.Run("explicit uid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		if err := r.UnbindGate(100); err == nil {
			t.Fatal("expect an unbinding error")
		}
	})

	t.Run("current uid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.uid = 100
		if err := r.UnbindGate(); err == nil {
			t.Fatal("expect an unbinding error")
		}
	})

	t.Run("missing uid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		if err := r.UnbindGate(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})
}

// TestRequestBindNode verifies the node binding paths.
func TestRequestBindNode(t *testing.T) {
	t.Run("explicit uid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		if err := r.BindNode(100); err != nil {
			t.Fatalf("bind node failed: %v", err)
		}
	})

	t.Run("current uid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.uid = 100
		if err := r.BindNode(); err != nil {
			t.Fatalf("bind node failed: %v", err)
		}
	})

	t.Run("missing uid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		if err := r.BindNode(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})

	t.Run("explicit uid unbind", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		if err := r.UnbindNode(100); err != nil {
			t.Fatalf("unbind node failed: %v", err)
		}
	})

	t.Run("current uid unbind", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.uid = 100
		if err := r.UnbindNode(); err != nil {
			t.Fatalf("unbind node failed: %v", err)
		}
	})

	t.Run("missing uid unbind", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		if err := r.UnbindNode(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})
}

// TestRequestSubscribe verifies the subscribe and unsubscribe paths.
func TestRequestSubscribe(t *testing.T) {
	t.Run("user targets", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.gid = "gate-1"

		// Locating the gate succeeds through the locator stub, but no endpoint is registered.
		_ = r.Subscribe("ch", 1, 2)
		_ = r.Unsubscribe("ch", 1, 2)
	})

	t.Run("conn target", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.gid = "gate-1"
		r.cid = 3

		_ = r.Subscribe("ch")
		_ = r.Unsubscribe("ch")
	})

	t.Run("missing gid", func(t *testing.T) {
		_, r := newWorkingRequest(t)

		if err := r.Subscribe("ch"); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
		if err := r.Unsubscribe("ch"); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})
}

// Node 层的函数任务、定时器仍通过 Proxy 提交。
func TestRequestInvoke(t *testing.T) {
	t.Run("global", func(t *testing.T) {
		_, r := newWorkingRequest(t)

		if err := r.Proxy().Invoke(func() {}); err != nil {
			t.Fatalf("invoke failed: %v", err)
		}
	})

}

// TestRequestAfterFunc verifies the delayed call helpers.
func TestRequestAfterFunc(t *testing.T) {
	t.Run("global", func(t *testing.T) {
		_, r := newWorkingRequest(t)

		done := make(chan struct{})
		timer, err := r.Proxy().AfterFunc(10*time.Millisecond, func() { close(done) })
		if err != nil {
			t.Fatalf("after func failed: %v", err)
		}
		if timer == nil {
			t.Fatal("timer should not be nil")
		}

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("after func should run")
		}
	})

	t.Run("global after invoke", func(t *testing.T) {
		_, r := newWorkingRequest(t)

		if _, err := r.Proxy().AfterInvoke(time.Millisecond, func() {}); err != nil {
			t.Fatalf("after invoke failed: %v", err)
		}
	})

}

// TestRequestGetIP verifies the client IP helper.
func TestRequestGetIP(t *testing.T) {
	t.Run("missing gid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		if _, err := r.GetIP(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})

	t.Run("with gid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.gid = "gate-1"

		if _, err := r.GetIP(); err == nil {
			t.Fatal("expect an error without a gate endpoint")
		}
	})
}

// TestRequestDeliver verifies the deliver helper.
func TestRequestDeliver(t *testing.T) {
	t.Run("self node", func(t *testing.T) {
		_, r := newWorkingRequest(t)

		if err := r.Deliver(&cluster.DeliverArgs{NID: "test-node-id"}); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})

	t.Run("other node", func(t *testing.T) {
		_, r := newWorkingRequest(t)

		if err := r.Deliver(&cluster.DeliverArgs{NID: "other", Message: &cluster.Message{Route: 1}}); err == nil {
			t.Fatal("expect an error without a node endpoint")
		}
	})
}

// TestRequestReply verifies the reply paths.
func TestRequestReply(t *testing.T) {
	t.Run("from gateway", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.gid = "gate-1"

		if err := r.Reply(&cluster.Message{Route: 1}); err == nil {
			t.Fatal("expect an error without a gate endpoint")
		}
	})

	t.Run("本地回复不追随后继", func(t *testing.T) {
		n := newTestNode(t)
		k := testKind(t, n, "room", 1, ignoreMessage)
		setWorking(n)
		old := testActor(t, k, 3)
		r := &request{node: n, sender: old, uid: 100}
		if err := r.Reply(&cluster.Message{Route: 1}); err != nil {
			t.Fatal(err)
		}
		old.RequestStop()
		waitActorReplyRegression(t, old.Done())
		testActor(t, k, 3)
		if err := r.Reply(&cluster.Message{Route: 1}); !errors.Is(err, errors.ErrActorNotStarted) {
			t.Fatal(err)
		}
	})

	t.Run("from self node", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.nid = "test-node-id"

		if err := r.Reply(&cluster.Message{Route: 1}); err != nil {
			t.Fatalf("reply from self node should be a no-op, got %v", err)
		}
	})

	t.Run("from other node", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.nid = "other-node"

		if err := r.Reply(&cluster.Message{Route: 1}); err == nil {
			t.Fatal("expect an error without a node endpoint")
		}
	})

	t.Run("illegal source", func(t *testing.T) {
		_, r := newWorkingRequest(t)

		if err := r.Reply(&cluster.Message{Route: 1}); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})
}

// TestRequestResponse verifies the response helper.
func TestRequestResponse(t *testing.T) {
	_, r := newWorkingRequest(t)
	r.gid = "gate-1"
	r.route = 1
	r.seq = 2

	if err := r.Response("payload"); err == nil {
		t.Fatal("expect an error without a gate endpoint")
	}
}

// TestRequestDisconnect verifies the disconnect helper.
func TestRequestDisconnect(t *testing.T) {
	t.Run("missing gid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		if err := r.Disconnect(); !errors.Is(err, errors.ErrIllegalOperation) {
			t.Fatalf("expect ErrIllegalOperation, got %v", err)
		}
	})

	t.Run("with gid", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		r.gid = "gate-1"

		if err := r.Disconnect(true); err == nil {
			t.Fatal("expect an error without a gate endpoint")
		}
	})
}

// TestRequestNewMeshClient verifies the mesh client helper.
func TestRequestNewMeshClient(t *testing.T) {
	t.Run("missing transporter", func(t *testing.T) {
		_, r := newWorkingRequest(t)
		if _, err := r.NewMeshClient("direct://127.0.0.1:1"); !errors.Is(err, errors.ErrMissingTransporter) {
			t.Fatalf("expect ErrMissingTransporter, got %v", err)
		}
	})

	t.Run("with transporter", func(t *testing.T) {
		_, r := newWorkingRequest(t, WithTransporter(&stubTransporter{}))
		if _, err := r.NewMeshClient("direct://127.0.0.1:1"); err == nil {
			t.Fatal("expect an error from the stubbed transporter")
		}
	})
}

// TestRequestRelease verifies releasing a request.
func TestRequestRelease(t *testing.T) {
	n := newTestNode(t)

	buf := buffer.NewBytes([]byte("hello"))
	r := &request{node: n, message: buf, ctx: context.Background()}
	r.enterActor(&Actor{})
	r.Defer(func() {})
	r.release()

	if r.message != nil || r.cache != nil || r.Actor() != nil {
		t.Fatal("request should be fully reset")
	}
	if r.chain == nil {
		t.Fatal("chain should be retained for reuse")
	}
	if r.ctx != context.Background() {
		t.Fatal("context should be reset to background")
	}

	executed := false
	r.Defer(func() { executed = true })
	r.chain.FireHead()
	if !executed {
		t.Fatal("retained chain should be reusable")
	}
}

// TestRequestInvokeOnShutNode verifies the invoke helper on a shut node.
func TestRequestInvokeOnShutNode(t *testing.T) {
	n := newTestNode(t)
	r := n.reqPool.Get().(*request)

	if err := r.Proxy().Invoke(func() {}); !errors.Is(err, errors.ErrNodeShutdown) {
		t.Fatalf("expect ErrNodeShutdown, got %v", err)
	}
}

// TestRequestAfterFuncOnShutNode verifies the delayed helpers on a shut node.
func TestRequestAfterFuncOnShutNode(t *testing.T) {
	n := newTestNode(t)
	r := n.reqPool.Get().(*request)

	if _, err := r.Proxy().AfterFunc(time.Millisecond, func() {}); !errors.Is(err, errors.ErrNodeShutdown) {
		t.Fatalf("expect ErrNodeShutdown, got %v", err)
	}
	if _, err := r.Proxy().AfterInvoke(time.Millisecond, func() {}); !errors.Is(err, errors.ErrNodeShutdown) {
		t.Fatalf("expect ErrNodeShutdown, got %v", err)
	}
}

// TestRequestConcurrentClone verifies that concurrent clones are safe.
func TestRequestConcurrentClone(t *testing.T) {
	_, r := newWorkingRequest(t)
	r.message = []byte("hello")
	r.uid = 1

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := r.Clone().(*request)
			c.release()
		}()
	}
	wg.Wait()
}
