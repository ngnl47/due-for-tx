package node

import (
	"context"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/chains"
	taskpool "github.com/dobyte/due/v2/task"
	"github.com/dobyte/due/v2/transport"
)

// Context is a message context.
//
// It wraps the basic information about the gateway, node, connection and user, and provides a
// series of methods such as route handling, message delivery and actor operations.
type Context interface {
	// GID returns the ID of the source gateway.
	GID() string
	// NID returns the ID of the source node.
	NID() string
	// CID returns the connection ID.
	CID() int64
	// UID returns the user ID.
	UID() int64
	// Seq returns the message sequence number.
	Seq() int32
	// Route returns the message route number.
	Route() int32
	// Event returns the event type.
	Event() cluster.Event
	// Kind returns the message kind, either an event or a request.
	Kind() Kind
	// Parse parses the message.
	//
	// By default it deserializes into the target value; when an encryptor is present and the
	// message comes from a gateway, it decrypts the message before deserializing. It reports an
	// error when the payload is empty, or when decryption or deserialization fails.
	Parse(v any) error
	// Defer 登记当前阶段的收尾函数，默认从头部执行，bottom 为真时追加到尾部。
	// 请求成功转交 Actor 时清空原链，投递失败时由原阶段执行。Task 继承原链。
	// Defer 与 PostRoute 只负责收尾，不能再转交上下文。
	Defer(fn func(), bottom ...bool)
	// Cancel cancels the defer call stack.
	Cancel()
	// Clone 复制消息及来源，不复制提交者的完成出口和收尾链。
	Clone() Context
	// Task 把当前上下文交给异步任务，调用方应立即返回。每个上下文最多调用一次，不能与 Next 混用。
	// Node 已停止时不提交，仍由当前阶段收尾。Actor 内的串行工作不得转交 Task。
	Task(fn func(ctx Context))
	// Proxy returns the node proxy.
	Proxy() *Proxy
	// Context returns the underlying standard context.
	Context() context.Context
	// SetValue sets a value on the context.
	SetValue(key, val any)
	// GetValue returns the value associated with key, or nil when it does not exist.
	GetValue(key any) any
	// GetIP returns the client IP. It reports an error when the source is illegal or the IP cannot
	// be retrieved.
	GetIP() (string, error)
	// Deliver delivers a message to a node for processing.
	Deliver(args *cluster.DeliverArgs) error
	// Reply replies with a message.
	//
	// According to the message source (gateway, actor or node), the message is sent back to the
	// corresponding target.
	Reply(message *cluster.Message) error
	// Response responds to the current route message.
	//
	// The response reuses the route number and sequence number of the original request.
	Response(message any) error
	// Disconnect closes the connection from the gateway. The optional force controls whether the
	// connection is disconnected forcibly; it is not forced by default.
	Disconnect(force ...bool) error
	// BindGate binds the gateway. When uid is not specified, the uid of the current context user is
	// used.
	BindGate(uid ...int64) error
	// UnbindGate unbinds the gateway. When uid is not specified, the uid of the current context
	// user is used.
	UnbindGate(uid ...int64) error
	// BindNode binds the node. When uid is not specified, the uid of the current context user is
	// used.
	BindNode(uid ...int64) error
	// UnbindNode unbinds the node. When uid is not specified, the uid of the current context user
	// is used.
	UnbindNode(uid ...int64) error
	// Subscribe subscribes to a channel. When uids are specified, it subscribes the user channels;
	// otherwise it subscribes the channel of the current connection.
	Subscribe(channel string, uids ...int64) error
	// Unsubscribe unsubscribes from a channel. When uids are specified, it unsubscribes the user
	// channels; otherwise it unsubscribes the channel of the current connection.
	Unsubscribe(channel string, uids ...int64) error
	// Next 只向装配时公开的方法投递一次。成功后调用方不能再使用请求，失败时仍可反馈。
	// 事件向订阅者投递独立副本，原事件仍归当前调用方。
	Next() error
	// Actor 返回当前执行实例，Node 入口为 nil。可保留本代句柄，不能保留请求。
	Actor() *Actor
	// NewMeshClient creates a new mesh service client.
	//
	// The target can be given in three forms:
	//   - direct connection: direct://127.0.0.1:8011
	//   - direct connection: direct://711baf8d-8a06-11ef-b7df-f4f19e1f0070
	//   - service discovery: discovery://service_name
	NewMeshClient(target string) (transport.Client, error)
	// enterActor 仅在成功交付后由目标执行者调用。
	enterActor(*Actor)
	runActor(bool)
	// swapOwner 更换当前分派方，返回此前的持有者。
	swapOwner(*contextOwner) *contextOwner
	execDefer()
	recycle()
	// release releases the context. It clears the fields and returns the context object to the
	// pool.
	release()
}

// Kind is the message kind.
type Kind int

// The kinds of a message.
const (
	Event   Kind = iota // Event: an event message
	Request             // Request: a request message
)

// contextOwner 由串行分派方复用。交付后只看自己的持有记录，不能再从可能已经回池的对象读取状态。
type contextOwner struct {
	current Context
}

func (o *contextOwner) take(ctx Context) {
	o.current = ctx
	ctx.swapOwner(o)
}

func (o *contextOwner) finish() {
	if o.current == nil {
		return
	}

	o.current.execDefer()
	if ctx := o.current; ctx != nil {
		o.current = nil
		ctx.swapOwner(nil)
		ctx.recycle()
	}
}

// contextState 随请求或事件移动。交付前解除关联，接收方永远不会改写发送方的持有记录。
type contextState struct {
	actor *Actor // 仅当前持有者读写，随 Context 一并转交
	owner *contextOwner
	chain *chains.Chain
}

func (s *contextState) swapOwner(next *contextOwner) *contextOwner {
	prev := s.owner
	s.owner = next
	return prev
}

func (s *contextState) Actor() *Actor { return s.actor }

func (s *contextState) enterActor(actor *Actor) {
	s.actor = actor
	s.Cancel()
}

func (s *contextState) Defer(fn func(), bottom ...bool) {
	if s.chain == nil {
		s.chain = chains.NewChain()
	}

	if len(bottom) > 0 && bottom[0] {
		s.chain.AddToTail(fn)
	} else {
		s.chain.AddToHead(fn)
	}
}

func (s *contextState) Cancel() {
	if s.chain != nil {
		s.chain.Release()
	}
}

func (s *contextState) execDefer() {
	if s.chain != nil {
		s.chain.FireHead()
	}
}

// Task 是最后一个执行阶段。回池后只通过预先取得的 Node 归还登记。
func submitContextTask(n *Node, ctx Context, fn func(Context)) {
	if !n.doAddWait() {
		return
	}

	if owner := ctx.swapOwner(nil); owner != nil {
		owner.current = nil
	}
	taskpool.Add(func() {
		defer n.doDoneWait()
		defer ctx.recycle()
		defer ctx.execDefer()
		fn(ctx)
	})
}
