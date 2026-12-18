package node

import (
	"context"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/transport"
)

// event is an event context.
type event struct {
	contextState
	node  *Node           // Node server
	ctx   context.Context // Context
	gid   string          // Gateway ID
	cid   int64           // Connection ID
	uid   int64           // User ID
	event cluster.Event   // Event type
}

// GID returns the gateway ID.
func (e *event) GID() string {
	return e.gid
}

// NID returns the node ID.
func (e *event) NID() string {
	return ""
}

// CID returns the connection ID.
func (e *event) CID() int64 {
	return e.cid
}

// UID returns the user ID.
func (e *event) UID() int64 {
	return e.uid
}

// Seq returns the message sequence number.
func (e *event) Seq() int32 {
	return 0
}

// Route returns the message route number.
func (e *event) Route() int32 {
	return 0
}

// Event returns the event type.
func (e *event) Event() cluster.Event {
	return e.event
}

// Kind returns the message kind.
func (e *event) Kind() Kind {
	return Event
}

// Parse parses the message.
func (e *event) Parse(v any) error {
	return errors.NewError(errors.ErrIllegalOperation)
}

// Clone clones the context.
func (e *event) Clone() Context {
	c := e.node.evtPool.Get().(*event)
	c.gid = e.gid
	c.cid = e.cid
	c.uid = e.uid
	c.ctx = e.ctx
	c.event = e.event
	c.actor = e.Actor()

	return c
}

// Task 将当前上下文交给异步任务。
func (e *event) Task(fn func(ctx Context)) {
	submitContextTask(e.node, e, fn)
}

// Next 仅为订阅此事件的 Kind 快照已有实例。每个消费者独占一份事件，不等待邮箱。
func (e *event) Next() error {
	for _, kind := range e.node.kinds {
		if kind.events[e.event] == nil {
			continue
		}
		kind.mu.RLock()
		actors := make([]*Actor, 0, len(kind.actors))
		for _, a := range kind.actors {
			actors = append(actors, a)
		}
		kind.mu.RUnlock()
		for _, a := range actors {
			clone := e.Clone()
			if err := a.send(clone, false); err != nil {
				clone.release()
			}
		}
	}
	return nil
}

func (e *event) runActor(start bool) {
	if start {
		safeCallContextHandler(e.Actor().kind.events[e.event], e)
	}
}

// Proxy returns the node proxy.
func (e *event) Proxy() *Proxy {
	return e.node.proxy
}

// Context returns the underlying standard context.
func (e *event) Context() context.Context {
	return e.ctx
}

// SetValue sets a value on the context.
func (e *event) SetValue(key, val any) {
	e.ctx = context.WithValue(e.ctx, key, val)
}

// GetValue returns the value associated with key.
func (e *event) GetValue(key any) any {
	return e.ctx.Value(key)
}

// BindGate binds the gateway.
func (e *event) BindGate(uid ...int64) error {
	switch {
	case len(uid) > 0:
		if err := e.node.proxy.BindGate(e.ctx, e.gid, e.cid, uid[0]); err != nil {
			return err
		}

		e.uid = uid[0]

		return nil
	case e.uid != 0:
		return e.node.proxy.BindGate(e.ctx, e.gid, e.cid, e.uid)
	default:
		return errors.ErrIllegalOperation
	}
}

// UnbindGate unbinds the gateway.
func (e *event) UnbindGate(uid ...int64) error {
	switch {
	case len(uid) > 0:
		return e.node.proxy.UnbindGate(e.ctx, uid[0])
	case e.uid != 0:
		return e.node.proxy.UnbindGate(e.ctx, e.uid)
	default:
		return errors.ErrIllegalOperation
	}
}

// BindNode binds the node.
func (e *event) BindNode(uid ...int64) error {
	switch {
	case len(uid) > 0:
		return e.node.proxy.BindNode(e.ctx, uid[0])
	case e.uid != 0:
		return e.node.proxy.BindNode(e.ctx, e.uid)
	default:
		return errors.ErrIllegalOperation
	}
}

// UnbindNode unbinds the node.
func (e *event) UnbindNode(uid ...int64) error {
	switch {
	case len(uid) > 0:
		return e.node.proxy.UnbindNode(e.ctx, uid[0])
	case e.uid != 0:
		return e.node.proxy.UnbindNode(e.ctx, e.uid)
	default:
		return errors.ErrIllegalOperation
	}
}

// Subscribe subscribes to a channel.
func (e *event) Subscribe(channel string, uids ...int64) error {
	if len(uids) > 0 {
		return e.node.proxy.Subscribe(e.ctx, &cluster.SubscribeArgs{
			Kind:    cluster.User,
			Targets: uids,
			Channel: channel,
		})
	} else {
		if e.gid == "" {
			return errors.ErrIllegalOperation
		}

		return e.node.proxy.Subscribe(e.ctx, &cluster.SubscribeArgs{
			GID:     e.gid,
			Kind:    cluster.Conn,
			Targets: []int64{e.cid},
			Channel: channel,
		})
	}
}

// Unsubscribe unsubscribes from a channel.
func (e *event) Unsubscribe(channel string, uids ...int64) error {
	if len(uids) > 0 {
		return e.node.proxy.Unsubscribe(e.ctx, &cluster.UnsubscribeArgs{
			Kind:    cluster.User,
			Targets: uids,
			Channel: channel,
		})
	} else {
		if e.gid == "" {
			return errors.ErrIllegalOperation
		}

		return e.node.proxy.Unsubscribe(e.ctx, &cluster.UnsubscribeArgs{
			GID:     e.gid,
			Kind:    cluster.Conn,
			Targets: []int64{e.cid},
			Channel: channel,
		})
	}
}

// GetIP returns the client IP.
func (e *event) GetIP() (string, error) {
	if e.gid == "" {
		return "", errors.ErrIllegalOperation
	}

	return e.node.proxy.GetIP(e.ctx, &cluster.GetIPArgs{
		GID:    e.gid,
		Kind:   cluster.Conn,
		Target: e.cid,
	})
}

// Deliver delivers a message to a node for processing.
func (e *event) Deliver(args *cluster.DeliverArgs) error {
	return e.node.proxy.Deliver(e.ctx, args)
}

// Reply replies with a message.
func (e *event) Reply(message *cluster.Message) error {
	if e.uid != 0 {
		return e.node.proxy.Push(e.ctx, &cluster.PushArgs{
			GID:     e.gid,
			Kind:    cluster.User,
			Target:  e.uid,
			Message: message,
		})
	} else {
		return e.node.proxy.Push(e.ctx, &cluster.PushArgs{
			GID:     e.gid,
			Kind:    cluster.Conn,
			Target:  e.cid,
			Message: message,
		})
	}
}

// Response responds to the current route message.
func (e *event) Response(message any) error {
	return errors.NewError(errors.ErrIllegalOperation)
}

// Disconnect closes the connection from the gateway.
func (e *event) Disconnect(force ...bool) error {
	if e.gid == "" {
		return errors.ErrIllegalOperation
	}

	return e.node.proxy.Disconnect(e.ctx, &cluster.DisconnectArgs{
		GID:    e.gid,
		Kind:   cluster.Conn,
		Target: e.cid,
		Force:  len(force) > 0 && force[0],
	})
}

// NewMeshClient creates a new mesh service client.
//
// The target can be given in three forms:
//   - direct connection: direct://127.0.0.1:8011
//   - direct connection: direct://711baf8d-8a06-11ef-b7df-f4f19e1f0070
//   - service discovery: discovery://service_name
func (e *event) NewMeshClient(target string) (transport.Client, error) {
	return e.node.proxy.NewMeshClient(target)
}

func (e *event) recycle() {
	e.release()
}

// release releases the event object.
func (e *event) release() {
	e.ctx = context.Background()
	e.gid = ""
	e.cid = 0
	e.uid = 0
	e.event = 0
	e.actor = nil

	e.Cancel()
	e.chain = nil

	e.node.evtPool.Put(e)
}
