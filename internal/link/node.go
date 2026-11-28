package link

import (
	"context"
	"sync"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/core/endpoint"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/internal/dispatcher"
	"github.com/dobyte/due/v2/internal/transporter/node"
	"github.com/dobyte/due/v2/locate"
	"github.com/dobyte/due/v2/log"
	"github.com/dobyte/due/v2/registry"
	"golang.org/x/sync/errgroup"
)

// sourceShardNum is the number of shards in the user source node cache. It is a power of two so
// that a bitwise AND can select a shard.
const sourceShardNum = 256

// sourceShard is one shard of the user source node cache.
//
// Shards are selected by hashing the low bits of the UID to reduce contention on the read-write
// lock. The trailing padding fills the struct up to a 64-byte cache line so that adjacent shards
// do not suffer from false sharing.
type sourceShard struct {
	rw               sync.RWMutex
	sources          map[int64]map[string]string
	bindingsReleased bool
	_                [31]byte
}

type NodeLinker struct {
	ctx        context.Context             // Context
	opts       *Options                    // Options
	builder    *node.Builder               // Builder
	dispatcher *dispatcher.Dispatcher      // Dispatcher
	shards     [sourceShardNum]sourceShard // User source node cache shards
}

func NewNodeLinker(ctx context.Context, opts *Options) *NodeLinker {
	l := &NodeLinker{
		ctx:        ctx,
		opts:       opts,
		dispatcher: dispatcher.NewDispatcher(opts.Dispatch),
		builder: node.NewBuilder(&node.ClientOptions{
			ID:                opts.ID,
			Kind:              opts.Kind,
			ConnNum:           opts.ConnNum,
			CallTimeout:       opts.CallTimeout,
			DialTimeout:       opts.DialTimeout,
			DialRetryTimes:    opts.DialRetryTimes,
			WriteTimeout:      opts.CommandWriteTimeout,
			WriteQueueSize:    opts.CommandQueueSize,
			FaultRecoveryTime: opts.FaultRecoveryTime,
		}),
	}

	for i := range l.shards {
		l.shards[i].sources = make(map[int64]map[string]string)
	}

	return l
}

// Close closes the clients to the business nodes and rejects new RPCs to them.
func (l *NodeLinker) Close() error {
	return l.builder.Close()
}

// shard returns the source cache shard that owns uid.
func (l *NodeLinker) shard(uid int64) *sourceShard {
	return &l.shards[uint64(uid)&(sourceShardNum-1)]
}

// HasNode reports whether the node identified by nid exists.
func (l *NodeLinker) HasNode(nid string) bool {
	_, err := l.dispatcher.FindEndpoint(nid)
	return err == nil
}

// AskNode reports whether the user is located on the node with the given name and instance ID
// nid.
func (l *NodeLinker) AskNode(ctx context.Context, uid int64, name, nid string) (string, bool, error) {
	if l.opts.Locator == nil {
		return "", false, errors.ErrNotFoundLocator
	}

	if insID, ok := l.doLoadSource(uid, name); ok {
		return insID, insID == nid, nil
	}

	insID, err := l.opts.Locator.LocateNode(ctx, uid, name)
	if err != nil {
		return "", false, err
	}

	if insID == "" {
		return "", false, errors.ErrNotFoundUserLocation
	}

	l.doStoreSource(uid, name, insID)

	return insID, insID == nid, nil
}

// LocateNode returns the node where the user is located.
func (l *NodeLinker) LocateNode(ctx context.Context, uid int64, name string) (string, error) {
	if l.opts.Locator == nil {
		return "", errors.ErrNotFoundLocator
	}

	nid, ok := l.doLoadSource(uid, name)
	if ok {
		return nid, nil
	}

	nid, err := l.opts.Locator.LocateNode(ctx, uid, name)
	if err != nil {
		return "", err
	}

	if nid == "" {
		return "", errors.ErrNotFoundUserLocation
	}

	l.doStoreSource(uid, name, nid)

	return nid, nil
}

// LocateNodes returns the list of nodes where the user is located.
func (l *NodeLinker) LocateNodes(ctx context.Context, uid int64) (map[string]string, error) {
	if l.opts.Locator == nil {
		return nil, errors.ErrNotFoundLocator
	}

	return l.opts.Locator.LocateNodes(ctx, uid)
}

// BindNode binds the user to the node with the given name and instance ID nid.
//
// A user may be bound to multiple node servers, but only one server per name. Binding to a server
// with the same name again overwrites the previous binding. The binding is propagated to the gate
// servers and other related node servers through publish-subscribe.
func (l *NodeLinker) BindNode(ctx context.Context, uid int64, name, nid string) error {
	if l.opts.Locator == nil {
		return errors.ErrNotFoundLocator
	}

	if err := l.opts.Locator.BindNode(ctx, uid, name, nid); err != nil {
		return err
	}

	l.doStoreSource(uid, name, nid)

	return nil
}

// UnbindNode unbinds the user from the node with the given name.
//
// The node instance ID is verified while unbinding, and the unbind fails when nid does not match.
// The unbind is propagated to the gate servers and other related node servers through
// publish-subscribe.
func (l *NodeLinker) UnbindNode(ctx context.Context, uid int64, name, nid string) error {
	if l.opts.Locator == nil {
		return errors.ErrNotFoundLocator
	}

	if err := l.opts.Locator.UnbindNode(ctx, uid, name, nid); err != nil {
		return err
	}

	l.doDeleteSource(uid, name, nid)

	return nil
}

// FetchNodeList returns the node services, optionally filtered by states.
func (l *NodeLinker) FetchNodeList(ctx context.Context, states ...cluster.State) ([]*registry.ServiceInstance, error) {
	services, err := l.opts.Registry.Services(ctx, cluster.Node.String())
	if err != nil {
		return nil, err
	}

	if len(states) == 0 {
		return services, nil
	}

	mp := make(map[string]struct{}, len(states))
	for _, state := range states {
		mp[state.String()] = struct{}{}
	}

	list := make([]*registry.ServiceInstance, 0, len(services))
	for i := range services {
		if _, ok := mp[services[i].State]; ok {
			list = append(list, services[i])
		}
	}

	return list, nil
}

// Deliver delivers a message to a node for handling.
func (l *NodeLinker) Deliver(ctx context.Context, args *DeliverArgs) error {
	var (
		err       error
		buf       buffer.Buffer
		isDeliver bool
	)

	switch b := args.Buffer.(type) {
	case []byte:
		buf = buffer.NewBytes(b)
	case buffer.Buffer:
		buf = b
	case *Message:
		if buf, err = l.PackMessage(b, false); err != nil {
			return err
		}
	default:
		return errors.ErrInvalidMessage
	}

	if args.NID != "" {
		client, err := l.doBuildClient(args.NID)
		if err != nil {
			buf.Release()
			return err
		} else {
			return client.Deliver(ctx, args.CID, args.UID, buf)
		}
	} else {
		if _, err = l.doRPC(ctx, args.Route, args.UID, func(ctx context.Context, client *node.Client) (bool, any, error) {
			isDeliver = true

			return false, nil, client.Deliver(ctx, args.CID, args.UID, buf)
		}); err != nil {
			if !isDeliver {
				buf.Release()
			}

			if !errors.Is(err, errors.ErrNotFoundUserLocation) {
				return err
			}
		}

		return nil
	}
}

// Trigger 并发向订阅节点投递事件，等待各节点的本地发送尝试结束。
// 成功入队不确认远端接收或处理；单节点错误记录日志，不阻止其他节点。
// 返回前结束 errgroup 并释放派生 context，不在后台保留这一组投递任务。
func (l *NodeLinker) Trigger(ctx context.Context, args *TriggerArgs) error {
	event, err := l.dispatcher.FindEvent(int(args.Event))
	if err != nil {
		return err
	}

	eg, ctx := errgroup.WithContext(ctx)

	event.VisitEndpoints(func(insID string, ep *endpoint.Endpoint) bool {
		eg.Go(func() error {
			client, err := l.builder.Build(ep.Address())
			if err != nil {
				log.Warnf("build node client failed, nid: %s, addr: %s, event: %v, cid: %d, uid: %d, err: %v", insID, ep.Address(), args.Event, args.CID, args.UID, err)
				return nil
			}

			if err = client.Trigger(ctx, args.Event, args.CID, args.UID); err != nil {
				log.Warnf("trigger event failed, nid: %s, event: %v, cid: %d, uid: %d, err: %v", insID, args.Event, args.CID, args.UID, err)
			}

			return nil
		})

		return true
	})

	return eg.Wait()
}

// GetState returns the state of the node identified by nid.
func (l *NodeLinker) GetState(ctx context.Context, nid string) (cluster.State, error) {
	client, err := l.doBuildClient(nid)
	if err != nil {
		return cluster.Shut, err
	}

	return client.GetState(ctx)
}

// SetState sets the state of the node identified by nid.
func (l *NodeLinker) SetState(ctx context.Context, nid string, state cluster.State) error {
	client, err := l.doBuildClient(nid)
	if err != nil {
		return err
	}

	return client.SetState(ctx, state)
}

// doRPC performs an RPC call against a node selected by the given route.
func (l *NodeLinker) doRPC(ctx context.Context, routeID int32, uid int64, fn func(ctx context.Context, client *node.Client) (bool, any, error)) (any, error) {
	var (
		err       error
		nid       string
		prev      string
		route     *dispatcher.Route
		client    *node.Client
		ep        *endpoint.Endpoint
		continued bool
		relocated bool
		reply     any
	)

	if route, err = l.dispatcher.FindRoute(routeID); err != nil {
		return nil, err
	}

	if uid == 0 && (route.Stateful() || route.Authorized()) {
		return nil, errors.ErrIllegalRequest
	}

	if l.opts.Kind == cluster.Gate && route.Internal() {
		return nil, errors.ErrIllegalRequest
	}

	for range 2 {
		if route.Stateful() {
			if nid, err = l.LocateNode(ctx, uid, route.Group()); err != nil {
				return nil, err
			}

			if nid == prev {
				return reply, err
			}

			prev = nid
		}

		if ep, err = route.FindEndpoint(nid); err != nil {
			if l.opts.Kind != cluster.Gate || !route.Stateful() || relocated || !errors.Is(err, errors.ErrNotFoundEndpoint) {
				return nil, err
			}
			// 尚未发送，条件失效旧缓存后只重新定位一次；不修改权威绑定。
			relocated = true
			l.doDeleteSource(uid, route.Group(), nid)
			if nid, err = l.LocateNode(ctx, uid, route.Group()); err != nil {
				return nil, err
			}
			// 定位期间成员名单可能更新，使用当前路由查找新宿主。
			if route, err = l.dispatcher.FindRoute(routeID); err != nil {
				return nil, err
			}
			if ep, err = route.FindEndpoint(nid); err != nil {
				return nil, err
			}
			prev = nid
		}

		if client, err = l.builder.Build(ep.Address()); err != nil {
			return nil, err
		}

		if continued, reply, err = fn(ctx, client); continued {
			if route.Stateful() {
				l.doDeleteSource(uid, route.Group(), prev)
			}
			continue
		}

		break
	}

	return reply, err
}

// doBuildClient builds a node client for the given instance ID.
func (l *NodeLinker) doBuildClient(nid string) (*node.Client, error) {
	if nid == "" {
		return nil, errors.ErrInvalidNID
	}

	ep, err := l.dispatcher.FindEndpoint(nid)
	if err != nil {
		return nil, err
	}

	return l.builder.Build(ep.Address())
}

// PackMessage packs a message into a buffer, optionally encrypting its payload.
func (l *NodeLinker) PackMessage(message *Message, encrypt bool) (buffer.Buffer, error) {
	return packMessage(l.opts.Codec, l.opts.Encryptor, message, encrypt, 0)
}

// doPackBuffer encodes message, encrypting the encoded bytes when encrypt is true.
func (l *NodeLinker) doPackBuffer(message any, encrypt bool) ([]byte, error) {
	return packBuffer(l.opts.Codec, l.opts.Encryptor, message, encrypt)
}

// ReleaseNodeBindings 释放本节点已有绑定的关闭等待，保留位置缓存和远端 Locator。
// 每个分片只释放一次，后续定位通知仍更新缓存，但不再增减绑定等待。
func (l *NodeLinker) ReleaseNodeBindings() {
	for i := range l.shards {
		sh := &l.shards[i]
		sh.rw.Lock()
		if !sh.bindingsReleased {
			sh.bindingsReleased = true
			if l.opts.DoneHandler != nil {
				for _, sources := range sh.sources {
					for _, nid := range sources {
						if nid == l.opts.ID {
							l.opts.DoneHandler()
						}
					}
				}
			}
		}
		sh.rw.Unlock()
	}
}

// doStoreSource 更新位置缓存；计数回调与缓存变更在同一分片锁内完成，避免释放越过登记。
func (l *NodeLinker) doStoreSource(uid int64, name, nid string) {
	sh := l.shard(uid)
	sh.rw.Lock()
	sources := sh.sources[uid]
	if sources == nil {
		sources = make(map[string]string)
		sh.sources[uid] = sources
	}
	oldNID, existed := sources[name]
	if !existed || oldNID != nid {
		sources[name] = nid
		if !sh.bindingsReleased {
			if existed && oldNID == l.opts.ID && l.opts.DoneHandler != nil {
				l.opts.DoneHandler()
			}
			if nid == l.opts.ID && l.opts.WaitHandler != nil {
				l.opts.WaitHandler()
			}
		}
	}
	sh.rw.Unlock()
}

// doDeleteSource 条件删除位置缓存；释放后的迟到解绑不再扣减等待计数。
func (l *NodeLinker) doDeleteSource(uid int64, name, nid string) {
	sh := l.shard(uid)
	sh.rw.Lock()
	sources := sh.sources[uid]
	if oldNID, ok := sources[name]; ok && oldNID == nid {
		if len(sources) == 1 {
			delete(sh.sources, uid)
		} else {
			delete(sources, name)
		}
		if !sh.bindingsReleased && oldNID == l.opts.ID && l.opts.DoneHandler != nil {
			l.opts.DoneHandler()
		}
	}
	sh.rw.Unlock()
}

// doLoadSource loads the node source of the user.
//
// It is called for every stateful message delivery. It takes the read lock on the shard selected
// by UID, avoiding the cache-line contention a global lock would cause under high-concurrency
// delivery.
func (l *NodeLinker) doLoadSource(uid int64, name string) (string, bool) {
	sh := l.shard(uid)

	sh.rw.RLock()
	sources, ok := sh.sources[uid]
	if ok {
		if nid, ok := sources[name]; ok {
			sh.rw.RUnlock()
			return nid, true
		}
	}
	sh.rw.RUnlock()

	return "", false
}

// WatchUserLocate watches user locate events and keeps the local source cache in sync.
func (l *NodeLinker) WatchUserLocate() {
	if l.opts.Locator == nil {
		return
	}

	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	watcher, err := l.opts.Locator.Watch(ctx, cluster.Node.String())
	cancel()
	if err != nil {
		log.Fatalf("user locate event watch failed: %v", err)
	}

	go func() {
		defer watcher.Stop()
		for {
			select {
			case <-l.ctx.Done():
				return
			default:
				events, err := watcher.Next()
				if err != nil {
					if errors.Is(err, errors.ErrWatcherStopped) {
						return
					} else {
						continue
					}
				}

				for _, event := range events {
					switch event.Type {
					case locate.BindNode:
						l.doStoreSource(event.UID, event.InsName, event.InsID)
					case locate.UnbindNode:
						l.doDeleteSource(event.UID, event.InsName, event.InsID)
					default:
						// ignore
					}
				}
			}
		}
	}()
}

// WatchClusterInstance watches cluster instance changes and refreshes the dispatcher.
func (l *NodeLinker) WatchClusterInstance() {
	ctx, cancel := context.WithTimeout(l.ctx, 3*time.Second)
	watcher, err := l.opts.Registry.Watch(ctx, cluster.Node.String())
	cancel()
	if err != nil {
		log.Fatalf("the cluster instance watch failed: %v", err)
	}

	go func() {
		defer watcher.Stop()
		for {
			select {
			case <-l.ctx.Done():
				return
			default:
				services, err := watcher.Next()
				if err != nil {
					if errors.Is(err, context.Canceled) || errors.Is(err, errors.ErrWatcherStopped) {
						return
					} else {
						continue
					}
				}

				l.dispatcher.ReplaceServices(services...)
			}
		}
	}()
}
