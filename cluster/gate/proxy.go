package gate

import (
	"context"
	"log/slog"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/internal/link"
	"github.com/dobyte/due/v2/log"
	"github.com/dobyte/due/v2/mode"
	"github.com/dobyte/due/v2/network"
	"github.com/dobyte/due/v2/packet"
	taskpool "github.com/dobyte/due/v2/task"
)

// proxy is the gate proxy.
//
// It handles internal communication with business nodes, user location, event triggering and
// message delivery.
type proxy struct {
	gate       *Gate            // gate
	nodeLinker *link.NodeLinker // node linker
}

// newProxy creates a gate proxy and builds the node linker from the gate options.
func newProxy(gate *Gate) *proxy {
	return &proxy{gate: gate, nodeLinker: link.NewNodeLinker(gate.ctx, &link.Options{
		ID:                  gate.opts.id,
		Kind:                cluster.Gate,
		Locator:             gate.opts.locator,
		Registry:            gate.opts.registry,
		Dispatch:            gate.opts.dispatch,
		ConnNum:             gate.opts.linker.connNum,
		CallTimeout:         gate.opts.linker.callTimeout,
		DialTimeout:         gate.opts.linker.dialTimeout,
		DialRetryTimes:      gate.opts.linker.dialRetryTimes,
		FaultRecoveryTime:   gate.opts.linker.faultRecoveryTime,
		CommandQueueSize:    gate.opts.linker.commandQueueSize,
		CommandWriteTimeout: gate.opts.linker.commandWriteTimeout,
	})}
}

// bindGate binds the user to this gate and records the binding in the locator, triggering the
// reconnect event on success.
func (p *proxy) bindGate(ctx context.Context, cid, uid int64) error {
	if p.gate.isShut() {
		return errors.ErrGateShutdown
	}

	if err := p.gate.opts.locator.BindGate(ctx, uid, p.gate.opts.id); err != nil {
		return err
	}

	taskpool.Add(func() {
		userLock := p.gate.userBindings.lock(uid)
		if p.gate.session.isBound(cid, uid) {
			p.trigger(context.Background(), cluster.Reconnect, cid, uid)
		}
		userLock.unlock()
	})

	return nil
}

// unbindGate unbinds the user from the gate.
func (p *proxy) unbindGate(ctx context.Context, cid, uid int64) error {
	if p.gate.isShut() {
		return errors.ErrGateShutdown
	}
	userLock := p.gate.userBindings.lock(uid)
	defer userLock.unlock()
	if userLock.retained > 0 {
		return nil
	}
	return p.cleanupGate(ctx, cid, uid)
}

// cleanupGate is also used by disconnect callbacks while Destroy rejects new business requests.
func (p *proxy) cleanupGate(ctx context.Context, cid, uid int64) error {
	if err := p.gate.opts.locator.UnbindGate(ctx, uid, p.gate.opts.id); err != nil {
		if mode.IsDebugMode() {
			log.Debugf("user unbind failed, gid: %s, cid: %d, uid: %d, err: %v", p.gate.opts.id, cid, uid, err)
		}

		return err
	} else {
		return nil
	}
}

// trigger 向订阅节点尝试投递连接事件。
// 远端路径只等待有界发送队列接纳，不确认 Node 收到或执行。
// Disconnect 在 Shut 阶段仍可尝试入队，但 Destroy 关闭链路时允许丢弃未写出的事件。
// context 取消后不再发起投递，不能将该通知用作必须成功的业务清理屏障。
func (p *proxy) trigger(ctx context.Context, event cluster.Event, cid, uid int64) {
	if ctx.Err() != nil {
		return
	}

	if event != cluster.Disconnect && p.gate.isShut() {
		return
	}

	if mode.IsDebugMode() {
		log.Debugf("trigger event, event: %v cid: %d uid: %d", event.String(), cid, uid)
	}

	if err := p.nodeLinker.Trigger(ctx, &link.TriggerArgs{
		Event: event,
		CID:   cid,
		UID:   uid,
	}); err != nil {
		switch {
		case errors.Is(err, errors.ErrNotFoundEvent), errors.Is(err, errors.ErrNotFoundUserLocation):
			log.Warnf("trigger event failed, cid: %d, uid: %d, event: %v, err: %v", cid, uid, event.String(), err)
		default:
			log.Errorf("trigger event failed, cid: %d, uid: %d, event: %v, err: %v", cid, uid, event.String(), err)
		}
	}
}

// deliver delivers a message.
//
// When route is 0 the message header is parsed from buf; otherwise route and seq must already
// describe buf, which lets a message that was unpacked and repacked on its way skip a second parse.
func (p *proxy) deliver(ctx context.Context, conn network.Conn, route, seq int32, buf buffer.Buffer) {
	observe := p.gate.opts.messageFailure
	if p.gate.isShut() {
		buf.Release()
		if observe != nil {
			observe(cluster.MessageShutdown)
		}
		return
	}

	var err error

	if route == 0 {
		if route, seq, err = packet.ExtractRouteSeq(buf); err != nil {
			buf.Release()
			if observe != nil {
				observe(cluster.MessageUnpack)
			} else {
				log.Errorf("unpack message failed: %v", err)
			}
			return
		}
	}

	cid, uid := conn.ID(), conn.UID()

	if err := p.nodeLinker.Deliver(ctx, &link.DeliverArgs{
		CID:    cid,
		UID:    uid,
		Route:  route,
		Buffer: buf,
	}); err != nil {
		reason := cluster.MessageDelivery
		switch {
		case errors.Is(err, errors.ErrNotFoundRoute):
			reason = cluster.MessageRoute
		case errors.Is(err, errors.ErrNotFoundEndpoint):
			reason = cluster.MessageEndpoint
		}
		if observe != nil {
			observe(reason)
		} else if reason == cluster.MessageDelivery {
			log.Errorf("deliver message failed, cid: %d uid: %d route: %d seq: %d, err: %v", cid, uid, route, seq, err)
		} else {
			log.Warnf("deliver message failed, cid: %d uid: %d route: %d seq: %d err: %v", cid, uid, route, seq, err)
		}
	} else if mode.IsDebugMode() && log.GetLogger().Enabled(ctx, slog.LevelDebug) {
		log.Debugf("deliver message success, cid: %d uid: %d route: %d seq: %d", cid, uid, route, seq)
	}
}

// watch starts watching user location changes and cluster instance changes.
func (p *proxy) watch() {
	p.nodeLinker.WatchUserLocate()

	p.nodeLinker.WatchClusterInstance()
}

// close closes the clients to the business nodes.
func (p *proxy) close() {
	if err := p.nodeLinker.Close(); err != nil {
		log.Errorf("close node linker failed: %v", err)
	}
}
