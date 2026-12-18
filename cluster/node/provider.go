package node

import (
	"context"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/log"
	"github.com/dobyte/due/v2/packet"
)

// provider is a service provider.
type provider struct {
	node *Node
}

// Trigger triggers an event for the given gateway ID, connection ID, user ID and event type. It
// returns [errors.ErrNodeShutdown] when the node has been shut down, otherwise the trigger error.
func (p *provider) Trigger(ctx context.Context, gid string, cid, uid int64, event cluster.Event) error {
	if p.node.isShut() {
		return errors.ErrNodeShutdown
	} else {
		return p.node.trigger.trigger(event, gid, cid, uid)
	}
}

// Deliver delivers a message buffer to the given gateway, node, connection and user. It returns the
// error reported when the delivery fails, and [errors.ErrNodeShutdown] when the node has been shut
// down.
func (p *provider) Deliver(ctx context.Context, gid, nid string, cid, uid int64, buf buffer.Buffer) error {
	if p.node.isShut() {
		buf.Release()
		p.node.messageRejected(cluster.MessageShutdown, 0)
		return errors.ErrNodeShutdown
	}

	route, seq, message, err := packet.UnpackMessage(buf)
	if err != nil {
		buf.Release()
		p.node.messageRejected(cluster.MessageUnpack, 0)
		return err
	}

	stateful, ok := p.node.router.CheckRouteStateful(route)
	if !ok && !p.node.router.HasDefaultRouteHandler() {
		buf.Release()
		p.node.messageRejected(cluster.MessageRoute, route)
		return nil
	}

	if stateful {
		if uid == 0 {
			buf.Release()
			p.node.messageRejected(cluster.MessageUID, 0)
			return errors.ErrInvalidArgument
		}

		if _, ok, err = p.node.proxy.AskNode(ctx, uid, p.node.opts.name, p.node.opts.id); err != nil {
			buf.Release()
			p.node.messageRejected(cluster.MessageLocate, 0)
			return err
		}

		if !ok {
			buf.Release()
			p.node.messageRejected(cluster.MessageSession, 0)
			return errors.ErrNotFoundSession
		}
	}

	return p.node.router.deliver(gid, nid, nil, cid, uid, seq, route, message)
}

// GetState returns the current node state. The error is always nil.
func (p *provider) GetState() (cluster.State, error) {
	return p.node.getState(), nil
}

// SetState sets the node state. It returns the error reported while setting the state.
func (p *provider) SetState(state cluster.State) error {
	return p.node.setState(state)
}

// messageRejected 仅记录本地路由分派前的拒绝。已返回给 Next 调用方的错误由调用方处理。
func (n *Node) messageRejected(reason cluster.MessageFailure, route int32) {
	if observe := n.opts.messageFailure; observe != nil {
		observe(reason)
	} else if reason == cluster.MessageRoute {
		log.Warnf("message routing does not register handler function, route: %v", route)
	}
}
