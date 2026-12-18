package node

import (
	"testing"
	"time"

	"github.com/dobyte/due/v2/cluster"
)

const (
	actorReplyRoute        int32 = 1
	actorReplyBarrierRoute int32 = 2
	actorReplyUID          int64 = 100
	actorReplySeq          int32 = 42
)

// actorReplyObservation captures a context before it is returned to the request pool.
type actorReplyObservation struct {
	sender   *Actor
	nid      string
	uid      int64
	seq      int32
	route    int32
	payload  string
	parseErr error
	replyErr error
}

// actorReplyCounts records handler calls on a single actor's dispatcher.
type actorReplyCounts struct {
	requests   int
	replies    int
	unexpected int
}

// waitActorReplyRegression waits for a synchronization signal with a bounded timeout.
func waitActorReplyRegression[T any](t *testing.T, ch <-chan T) T {
	t.Helper()

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()

	select {
	case value := <-ch:
		return value
	case <-timer.C:
		t.Fatal("timed out waiting for the actor reply regression signal")
		var zero T
		return zero
	}
}

// observeActorReply captures the original source and the message metadata.
func observeActorReply(ctx Context) actorReplyObservation {
	observation := actorReplyObservation{
		sender: ctx.(*request).sender,
		nid:    ctx.NID(),
		uid:    ctx.UID(),
		seq:    ctx.Seq(),
		route:  ctx.Route(),
	}
	observation.parseErr = ctx.Parse(&observation.payload)

	return observation
}

// checkActorReplyObservation verifies the source, payload and unchanged reply metadata.
func checkActorReplyObservation(t *testing.T, n *Node, observation actorReplyObservation, sender *Actor, payload string) {
	t.Helper()

	if observation.parseErr != nil || observation.replyErr != nil {
		t.Fatalf("parse failed: %v; response failed: %v", observation.parseErr, observation.replyErr)
	}
	if observation.sender != sender || observation.nid != n.opts.id {
		t.Errorf("unexpected message source: actor %p, node %q; want actor %p, node %q", observation.sender, observation.nid, sender, n.opts.id)
	}
	if observation.uid != actorReplyUID || observation.seq != actorReplySeq || observation.route != actorReplyRoute {
		t.Errorf("unexpected message metadata: uid %d, seq %d, route %d", observation.uid, observation.seq, observation.route)
	}
	if observation.payload != payload {
		t.Errorf("unexpected payload: %q; want %q", observation.payload, payload)
	}
}

// TestActorDeliverResponseDoesNotFeedback verifies direct and deferred responses do not re-enter
// the route that received a direct actor delivery.
func TestActorDeliverResponseDoesNotFeedback(t *testing.T) {
	for _, tt := range []struct {
		name     string
		deferred bool
	}{
		{name: "response"},
		{name: "deferred response", deferred: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t)
			responses := make(chan actorReplyObservation, 1)
			checkpoints := make(chan int, 1)
			calls := 0
			k := replyKind(t, n, map[int32]RouteHandler{
				actorReplyRoute: func(ctx Context) {
					calls++
					// Reply only to the first message so a regression cannot loop indefinitely.
					if calls != 1 {
						return
					}

					observation := observeActorReply(ctx)
					respond := func() {
						observation.replyErr = ctx.Response("reply")
						responses <- observation
					}
					if tt.deferred {
						ctx.Defer(respond)
					} else {
						respond()
					}
				},
				actorReplyBarrierRoute: func(ctx Context) { checkpoints <- calls },
			})

			setWorking(n)
			actor := testActor(t, k, 1)
			if err := actor.Deliver(actorReplyUID, &cluster.Message{Route: actorReplyRoute, Seq: actorReplySeq, Data: "request"}); err != nil {
				t.Fatalf("deliver failed: %v", err)
			}
			checkActorReplyObservation(t, n, waitActorReplyRegression(t, responses), nil, "request")

			// The same-queue barrier follows any message enqueued by Response before it returned.
			if err := actor.Deliver(actorReplyUID, &cluster.Message{Route: actorReplyBarrierRoute}); err != nil {
				t.Fatalf("message barrier failed: %v", err)
			}
			if got := waitActorReplyRegression(t, checkpoints); got != 1 {
				t.Fatalf("a single delivery invoked the handler %d times; want 1", got)
			}
		})
	}
}

// TestActorPushReplyDoesNotFeedback verifies a reply reaches the sending actor once, including
// when it is also the receiving actor, and that replying to the response does not feed back.
func TestActorPushReplyDoesNotFeedback(t *testing.T) {
	for _, tt := range []struct {
		name string
		self bool
	}{
		{name: "another actor"},
		{name: "self", self: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			n := newTestNode(t)
			var forwardErr error
			requests := make(chan actorReplyObservation, 1)
			replies := make(chan actorReplyObservation, 1)
			checkpoints := make(chan actorReplyCounts, 1)
			var sourceCounts, receiverCounts actorReplyCounts
			countsFor := func(c Context) *actorReplyCounts {
				if c.Actor().ID() == 1 {
					return &sourceCounts
				}
				return &receiverCounts
			}
			k := replyKind(t, n, map[int32]RouteHandler{
				actorReplyRoute: func(ctx Context) {
					counts := countsFor(ctx)
					observation := observeActorReply(ctx)
					switch observation.payload {
					case "request":
						counts.requests++
						if counts.requests == 1 {
							observation.replyErr = ctx.Response("reply")
							requests <- observation
						}
					case "reply":
						counts.replies++
						if counts.replies == 1 {
							observation.replyErr = ctx.Response("terminal")
							replies <- observation
						}
					default:
						// 来源错误时可能收到一条终止消息，不能再应答。
						counts.unexpected++
					}
				},
				actorReplyBarrierRoute: func(ctx Context) { checkpoints <- *countsFor(ctx) },
			})
			if err := k.Expose(actorReplyRoute, ActorRoute{Bound: true, Handler: func(ctx Context) { forwardErr = ctx.Next() }}); err != nil {
				t.Fatal(err)
			}
			setWorking(n)
			source := testActor(t, k, 1)
			receiver := source
			if !tt.self {
				receiver = testActor(t, k, 2)
			}
			if err := receiver.Bind(actorReplyUID); err != nil {
				t.Fatal(err)
			}

			if err := source.Push(actorReplyUID, &cluster.Message{Route: actorReplyRoute, Seq: actorReplySeq, Data: "request"}); err != nil {
				t.Fatalf("push failed: %v", err)
			}
			pushed := waitActorReplyRegression(t, n.router.receive())
			checkActorReplyObservation(t, n, observeActorReply(pushed), source, "request")
			n.router.handle(pushed)
			if forwardErr != nil {
				t.Fatalf("forward to actor failed: %v", forwardErr)
			}

			checkActorReplyObservation(t, n, waitActorReplyRegression(t, requests), source, "request")
			checkActorReplyObservation(t, n, waitActorReplyRegression(t, replies), nil, "reply")

			if err := source.Deliver(actorReplyUID, &cluster.Message{Route: actorReplyBarrierRoute}); err != nil {
				t.Fatalf("source message barrier failed: %v", err)
			}
			wantSource := actorReplyCounts{replies: 1}
			if tt.self {
				wantSource.requests = 1
			}
			if got := waitActorReplyRegression(t, checkpoints); got != wantSource {
				t.Errorf("unexpected source handler calls: %+v; want %+v", got, wantSource)
			}

			if !tt.self {
				if err := receiver.Deliver(actorReplyUID, &cluster.Message{Route: actorReplyBarrierRoute}); err != nil {
					t.Fatalf("receiver message barrier failed: %v", err)
				}
				if got := waitActorReplyRegression(t, checkpoints); got != (actorReplyCounts{requests: 1}) {
					t.Errorf("unexpected receiver handler calls: %+v", got)
				}
			}
		})
	}
}

func replyKind(t *testing.T, n *Node, routes map[int32]RouteHandler) *ActorKind {
	t.Helper()
	k, err := n.Proxy().RegisterActorKind("reply", 4, nil)
	if err != nil {
		t.Fatal(err)
	}
	for route, fn := range routes {
		if err := k.AddMethod(route, func(c Context, _ any) ([]byte, error) { fn(c); return nil, nil }); err != nil {
			t.Fatal(err)
		}
	}
	return k
}
