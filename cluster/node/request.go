// Author: fuxiao
// Email: 576101059@qq.com
// Date: 2022/6/19 12:20 PM
// Desc: TODO

package node

import (
	"context"
	"slices"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/encoding/json"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/log"
	"github.com/dobyte/due/v2/transport"
	"github.com/jinzhu/copier"
)

// request is a request context.
type request struct {
	contextState
	node      *Node
	ctx       context.Context // Context
	gid       string          // Source gateway ID
	nid       string          // Source node ID
	sender    *Actor          // 本地回复只发给原实例
	method    *actorMethod
	complete  func(ActorResult)
	cid       int64  // Connection ID
	uid       int64  // User ID
	seq       int32  // Message sequence number
	route     int32  // Message route number
	message   any    // Message data
	plaintext []byte // Message plaintext
	cache     []byte // Serialized message cache, reused across clones to avoid re-serializing
}

// GID returns the gateway ID.
func (r *request) GID() string {
	return r.gid
}

// NID returns the node ID.
func (r *request) NID() string {
	return r.nid
}

// CID returns the connection ID.
func (r *request) CID() int64 {
	return r.cid
}

// UID returns the user ID.
func (r *request) UID() int64 {
	return r.uid
}

// Seq returns the message sequence number.
func (r *request) Seq() int32 {
	return r.seq
}

// Route returns the message route number.
func (r *request) Route() int32 {
	return r.route
}

// Event returns the event type, which is always 0 for a request.
func (r *request) Event() cluster.Event {
	return 0
}

// Kind returns the message kind of the context.
func (r *request) Kind() Kind {
	return Request
}

// Parse parses the message into v.
//
// An empty payload leaves v untouched and reports no error, and the cached plaintext is reused so
// that a repeated parse does not decrypt the message again.
func (r *request) Parse(v any) error {
	if r.plaintext != nil {
		return r.node.opts.codec.Unmarshal(r.plaintext, v)
	}

	var msg []byte

	switch m := r.message.(type) {
	case buffer.Buffer:
		msg = m.Bytes()
	case []byte:
		msg = m
	default:
		return copier.CopyWithOption(v, m, copier.Option{
			DeepCopy: true,
		})
	}

	if len(msg) == 0 {
		return nil
	}

	if r.gid != "" && r.node.opts.encryptor != nil {
		if err := r.decrypt(msg); err != nil {
			return err
		}

		return r.node.opts.codec.Unmarshal(r.plaintext, v)
	}

	return r.node.opts.codec.Unmarshal(msg, v)
}

// decrypt decrypts a message delivered by a gateway and caches the plaintext on the request.
func (r *request) decrypt(msg []byte) error {
	data, err := r.node.opts.encryptor.Decrypt(msg)
	if err != nil {
		return err
	}

	r.plaintext = data

	return nil
}

// Clone clones the Context.
func (r *request) Clone() Context {
	c := r.node.reqPool.Get().(*request)
	c.ctx = r.ctx
	c.gid = r.gid
	c.nid = r.nid
	c.cid = r.cid
	c.uid = r.uid
	c.sender = r.sender
	c.method = r.method
	c.seq = r.seq
	c.route = r.route
	c.actor = r.Actor()

	switch m := r.message.(type) {
	case buffer.Buffer:
		message := make([]byte, m.Len())
		offset := 0
		m.VisitBytes(func(bytes []byte) bool {
			offset += copy(message[offset:], bytes)
			return true
		})
		c.message = message
	case []byte:
		message := make([]byte, len(m))
		copy(message, m)
		c.message = message
	default:
		// Cache the serialization result on the request so that repeated clones (for example when
		// forwarding a message to multiple actors) serialize only once.
		if r.cache == nil {
			if msg, err := json.Marshal(m); err != nil {
				log.Warnf("marshal request message failed: %v", err)
			} else {
				r.cache = msg
			}
		}

		if r.cache != nil {
			message := make([]byte, len(r.cache))
			copy(message, r.cache)
			c.message = message
		}
	}

	// The plaintext may share its backing array with the message of this request, and the message is
	// released once the request is recycled; copy it to keep the clone independent.
	c.plaintext = slices.Clone(r.plaintext)

	return c
}

// Task 将当前上下文交给异步任务。
func (r *request) Task(fn func(ctx Context)) {
	submitContextTask(r.node, r, fn)
}

// Next 只查当前路由的既有目标。共享 Router 不等待激活或邮箱空位。
func (r *request) Next() error {
	if r.uid <= 0 {
		return errors.ErrMissingDispatchStrategy
	}
	m := r.method
	if m == nil || r.Actor() != nil {
		return errors.ErrUnregisterRoute
	}
	var (
		a   *Actor
		err error
	)
	if m.bound {
		a, err = m.kind.LookupBound(r.uid)
	} else {
		a, err = m.kind.Lookup(r.uid)
	}
	if err != nil {
		return err
	}
	owner := r.swapOwner(nil)
	if err = a.send(r, false); err != nil {
		r.swapOwner(owner)
		return err
	}
	if owner != nil {
		owner.current = nil
	}
	return nil
}

// Proxy returns the proxy API.
func (r *request) Proxy() *Proxy {
	return r.node.proxy
}

// Context returns the context.
func (r *request) Context() context.Context {
	return r.ctx
}

// SetValue sets a value on the context.
func (r *request) SetValue(key, val any) {
	r.ctx = context.WithValue(r.ctx, key, val)
}

// GetValue returns the value associated with key from the context.
func (r *request) GetValue(key any) any {
	return r.ctx.Value(key)
}

// BindGate binds the gateway.
func (r *request) BindGate(uid ...int64) error {
	switch {
	case len(uid) > 0:
		if err := r.node.proxy.BindGate(r.ctx, r.gid, r.cid, uid[0]); err != nil {
			return err
		}

		r.uid = uid[0]

		return nil
	case r.uid != 0:
		return r.node.proxy.BindGate(r.ctx, r.gid, r.cid, r.uid)
	default:
		return errors.ErrIllegalOperation
	}
}

// UnbindGate unbinds the gateway.
func (r *request) UnbindGate(uid ...int64) error {
	switch {
	case len(uid) > 0:
		return r.node.proxy.UnbindGate(r.ctx, uid[0])
	case r.uid != 0:
		return r.node.proxy.UnbindGate(r.ctx, r.uid)
	default:
		return errors.ErrIllegalOperation
	}
}

// BindNode binds the node.
func (r *request) BindNode(uid ...int64) error {
	switch {
	case len(uid) > 0:
		return r.node.proxy.BindNode(r.ctx, uid[0])
	case r.uid != 0:
		return r.node.proxy.BindNode(r.ctx, r.uid)
	default:
		return errors.ErrIllegalOperation
	}
}

// UnbindNode unbinds the node.
func (r *request) UnbindNode(uid ...int64) error {
	switch {
	case len(uid) > 0:
		return r.node.proxy.UnbindNode(r.ctx, uid[0])
	case r.uid != 0:
		return r.node.proxy.UnbindNode(r.ctx, r.uid)
	default:
		return errors.ErrIllegalOperation
	}
}

// Subscribe subscribes to a channel.
func (r *request) Subscribe(channel string, uids ...int64) error {
	if len(uids) > 0 {
		return r.node.proxy.Subscribe(r.ctx, &cluster.SubscribeArgs{
			Kind:    cluster.User,
			Targets: uids,
			Channel: channel,
		})
	} else {
		if r.gid == "" {
			return errors.ErrIllegalOperation
		}

		return r.node.proxy.Subscribe(r.ctx, &cluster.SubscribeArgs{
			GID:     r.gid,
			Kind:    cluster.Conn,
			Targets: []int64{r.cid},
			Channel: channel,
		})
	}
}

// Unsubscribe unsubscribes from a channel.
func (r *request) Unsubscribe(channel string, uids ...int64) error {
	if len(uids) > 0 {
		return r.node.proxy.Unsubscribe(r.ctx, &cluster.UnsubscribeArgs{
			Kind:    cluster.User,
			Targets: uids,
			Channel: channel,
		})
	} else {
		if r.gid == "" {
			return errors.ErrIllegalOperation
		}

		return r.node.proxy.Unsubscribe(r.ctx, &cluster.UnsubscribeArgs{
			GID:     r.gid,
			Kind:    cluster.Conn,
			Targets: []int64{r.cid},
			Channel: channel,
		})
	}
}

// GetIP returns the client IP.
func (r *request) GetIP() (string, error) {
	if r.gid == "" {
		return "", errors.ErrIllegalOperation
	}

	return r.node.proxy.GetIP(r.ctx, &cluster.GetIPArgs{
		GID:    r.gid,
		Kind:   cluster.Conn,
		Target: r.cid,
	})
}

// Deliver delivers a message to a node for handling.
func (r *request) Deliver(args *cluster.DeliverArgs) error {
	return r.node.proxy.Deliver(r.ctx, args)
}

// Reply replies with a message.
func (r *request) Reply(message *cluster.Message) error {
	switch {
	case r.gid != "": // From a gateway
		return r.node.proxy.Push(r.ctx, &cluster.PushArgs{
			GID:     r.gid,
			Kind:    cluster.Conn,
			Target:  r.cid,
			Message: message,
		})
	case r.sender != nil:
		return r.sender.Deliver(r.uid, message)
	case r.nid != "": // From another node
		if r.nid == r.node.opts.id {
			return nil
		}

		return r.node.proxy.Deliver(r.ctx, &cluster.DeliverArgs{
			NID:     r.nid,
			UID:     r.uid,
			Message: message,
		})
	default:
		return errors.ErrIllegalOperation
	}
}

// Response responds with a message.
func (r *request) Response(message any) error {
	return r.Reply(&cluster.Message{
		Route: r.route,
		Seq:   r.seq,
		Data:  message,
	})
}

// Disconnect closes the connection that comes from a gateway.
func (r *request) Disconnect(force ...bool) error {
	if r.gid == "" {
		return errors.ErrIllegalOperation
	}

	return r.node.proxy.Disconnect(r.ctx, &cluster.DisconnectArgs{
		GID:    r.gid,
		Kind:   cluster.Conn,
		Target: r.cid,
		Force:  len(force) > 0 && force[0],
	})
}

// NewMeshClient creates a new microservice client.
//
// target supports three modes:
//
//	service direct mode:    direct://127.0.0.1:8011
//	service direct mode:    direct://711baf8d-8a06-11ef-b7df-f4f19e1f0070
//	service discovery mode: discovery://service_name
func (r *request) NewMeshClient(target string) (transport.Client, error) {
	return r.node.proxy.NewMeshClient(target)
}

// recycle 仅由最后一个持有者调用。未入队的消息由提交方直接 release。
func (r *request) recycle() {
	if handler := r.node.router.postRouteHandler; handler != nil {
		safeCallContextHandler(handler, r)
	}
	r.release()
}

// release 清空请求并归还对象池，保留空链供下次使用。
func (r *request) release() {
	if b, ok := r.message.(buffer.Buffer); ok {
		b.Release()
	}

	r.ctx = context.Background()
	r.gid = ""
	r.cid = 0
	r.uid = 0
	r.sender = nil
	r.method = nil
	r.complete = nil
	r.nid = ""
	r.seq = 0
	r.route = 0
	r.message = nil
	r.plaintext = nil
	r.cache = nil
	r.actor = nil

	r.Cancel()

	r.node.reqPool.Put(r)
}
