package gate

import (
	"context"
	"time"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/log"
	"github.com/dobyte/due/v2/task"
)

// provider is the gate service provider.
//
// It handles the management requests forwarded by the internal RPC link server.
type provider struct {
	gate *Gate // gate
}

// Bind binds the user to the gate.
func (p *provider) Bind(ctx context.Context, cid, uid int64) error {
	if p.gate.isShut() {
		return errors.ErrGateShutdown
	}

	if cid <= 0 || uid <= 0 {
		return errors.ErrInvalidArgument
	}

	// Serialize requests for the same connection, including UID changes, so an older failure
	// cannot roll back a newer request for that CID. Disconnect never takes this lock.
	connLock := p.gate.connBindings.lock(cid)
	err := p.bindConn(ctx, cid, uid)
	connLock.unlock()
	return err
}

// bindConn updates a connection's identity while the caller holds its connection binding lock.
func (p *provider) bindConn(ctx context.Context, cid, uid int64) error {
	previousUID, err := p.gate.session.uid(cid)
	if err != nil {
		return err
	}
	if previousUID != 0 && previousUID != uid {
		if err := p.unbindPrevious(ctx, cid, previousUID); err != nil {
			return err
		}
	}
	if p.gate.isShut() {
		return errors.ErrGateShutdown
	}

	if err := p.gate.session.bind(cid, uid); err != nil {
		return err
	}

	// session.bind 可能同步关闭旧连接，不能置于 UID 控制锁内。
	// 本地身份准备后，定位写入与释放/清理按同一 UID 串行。
	userLock := p.gate.userBindings.lock(uid)
	defer userLock.unlock()
	if !p.gate.session.isBound(cid, uid) {
		return errors.ErrNotFoundSession
	}
	if err := p.gate.proxy.bindGate(ctx, cid, uid); err != nil {
		if p.gate.session.isBound(cid, uid) {
			_ = p.gate.session.unbind(cid, uid)
		}
		if cleanupErr := p.gate.cleanupUserBinding(ctx, uid, userLock); cleanupErr != nil {
			log.Warnf("清理失败绑定的位置失败 uid=%d gid=%s err=%v", uid, p.gate.opts.id, cleanupErr)
		}
		return err
	}
	if !p.gate.session.isBound(cid, uid) {
		if err := p.gate.cleanupUserBinding(ctx, uid, userLock); err != nil {
			return err
		}
		return errors.ErrNotFoundSession
	}
	return nil
}

// unbindPrevious 在同一 UID 临界区完成资格检查与本地身份解除。
// 不同时持有新旧 UID 的锁；清理失败时保留旧身份，允许调用方重试。
func (p *provider) unbindPrevious(ctx context.Context, cid, uid int64) error {
	userLock := p.gate.userBindings.lock(uid)
	defer userLock.unlock()
	if !p.gate.session.isBound(cid, uid) {
		return nil
	}
	if userLock.retained == 0 {
		if err := p.gate.proxy.cleanupGate(ctx, cid, uid); err != nil {
			return err
		}
	}
	// 本地可能已被另一 CID 替换；其定位写入要等待同一 UID 锁，无需覆盖写回。
	_ = p.gate.session.unbind(cid, uid)
	return nil
}

// cleanupStaleBinding 按当前物理身份与逻辑资格核对条件解绑。
func (p *provider) cleanupStaleBinding(ctx context.Context, uid int64) error {
	userLock := p.gate.userBindings.lock(uid)
	defer userLock.unlock()
	return p.gate.cleanupUserBinding(ctx, uid, userLock)
}

// Unbind unbinds the user from the gate.
func (p *provider) Unbind(ctx context.Context, uid int64) error {
	if p.gate.isShut() {
		return errors.ErrGateShutdown
	}

	if uid == 0 {
		return errors.ErrInvalidArgument
	}

	userLock := p.gate.userBindings.lock(uid)
	_, err := p.gate.session.remove(uid)
	userLock.unlock()
	if err != nil {
		return err
	}

	return p.cleanupStaleBinding(ctx, uid)
}

// GetIP returns the client IP address.
func (p *provider) GetIP(ctx context.Context, kind cluster.Session, target int64) (string, error) {
	if p.gate.isShut() {
		return "", errors.ErrGateShutdown
	} else {
		return p.gate.session.remoteIP(kind, target)
	}
}

// IsOnline reports whether the session is online.
func (p *provider) IsOnline(ctx context.Context, kind cluster.Session, target int64) (bool, error) {
	if p.gate.isShut() {
		return false, errors.ErrGateShutdown
	} else {
		return p.gate.session.has(kind, target)
	}
}

// Stat returns the total number of sessions.
func (p *provider) Stat(ctx context.Context, kind cluster.Session) (int64, error) {
	if p.gate.isShut() {
		return 0, errors.ErrGateShutdown
	} else {
		return p.gate.session.stat(kind)
	}
}

// Disconnect disconnects the session.
func (p *provider) Disconnect(ctx context.Context, kind cluster.Session, target int64, force bool) error {
	if p.gate.isShut() {
		return errors.ErrGateShutdown
	} else {
		return p.gate.session.close(kind, target, force)
	}
}

// Push pushes a message.
//
// 用户无物理连接时异步清理位置；已重绑或仍持有逻辑保留资格的用户不解绑。
func (p *provider) Push(ctx context.Context, kind cluster.Session, target int64, disconnect bool, buf buffer.Buffer) error {
	if p.gate.isShut() {
		buf.Release()
		return errors.ErrGateShutdown
	}
	if handler := p.gate.opts.pushHandler; handler != nil {
		handled, err := handler(ctx, kind, target, disconnect, buf)
		if handled || err != nil {
			buf.Release()
			return err
		}
	}

	if err := p.gate.session.push(kind, target, disconnect, buf); err != nil {
		if kind == cluster.User && errors.Is(err, errors.ErrNotFoundSession) {
			// The cleanup outlives the request, so it uses the component context instead of the
			// caller context, bounded like the disconnect cleanup. The caller context may be
			// canceled once the request returns, and an unbounded locator call would keep the
			// user binding lock for the whole shard.
			task.Add(func() {
				userLock := p.gate.userBindings.lock(target)
				if online, _ := p.gate.session.has(cluster.User, target); !online && userLock.retained == 0 {
					ctx, cancel := context.WithTimeout(p.gate.ctx, 3*time.Second)
					err := p.gate.opts.locator.UnbindGate(ctx, target, p.gate.opts.id)
					cancel()
					if err != nil {
						log.Errorf("unbind gate failed, uid = %d gid = %s err = %v", target, p.gate.opts.id, err)
					}
				}
				userLock.unlock()
			})
		}

		return err
	}

	return nil
}

// Multicast pushes a multicast message.
func (p *provider) Multicast(ctx context.Context, kind cluster.Session, targets []int64, disconnect bool, buf buffer.Buffer) (int64, error) {
	if p.gate.isShut() {
		buf.Release()
		return 0, errors.ErrGateShutdown
	} else {
		return p.batchPush(ctx, BatchPushRequest{Operation: BatchMulticast, Kind: kind, Targets: targets, Disconnect: disconnect}, buf)
	}
}

// Broadcast pushes a broadcast message.
func (p *provider) Broadcast(ctx context.Context, kind cluster.Session, disconnect bool, buf buffer.Buffer) (int64, error) {
	if p.gate.isShut() {
		buf.Release()
		return 0, errors.ErrGateShutdown
	} else {
		return p.batchPush(ctx, BatchPushRequest{Operation: BatchBroadcast, Kind: kind, Disconnect: disconnect}, buf)
	}
}

// Publish publishes a channel message.
func (p *provider) Publish(ctx context.Context, channel string, disconnect bool, buf buffer.Buffer) (int64, error) {
	if p.gate.isShut() {
		buf.Release()
		return 0, errors.ErrGateShutdown
	} else {
		return p.batchPush(ctx, BatchPushRequest{Operation: BatchPublish, Channel: channel, Disconnect: disconnect}, buf)
	}
}

// Subscribe subscribes to a channel.
func (p *provider) Subscribe(ctx context.Context, kind cluster.Session, targets []int64, channel string) error {
	if p.gate.isShut() {
		return errors.ErrGateShutdown
	} else {
		return p.subscription(ctx, SubscriptionRequest{Kind: kind, Targets: targets, Channel: channel})
	}
}

// Unsubscribe unsubscribes from a channel.
func (p *provider) Unsubscribe(ctx context.Context, kind cluster.Session, targets []int64, channel string) error {
	if p.gate.isShut() {
		return errors.ErrGateShutdown
	} else {
		return p.subscription(ctx, SubscriptionRequest{Kind: kind, Targets: targets, Channel: channel, Unsubscribe: true})
	}
}

// GetState returns the current state.
func (p *provider) GetState() (cluster.State, error) {
	return p.gate.getState(), nil
}

// SetState sets the state.
func (p *provider) SetState(state cluster.State) error {
	return p.gate.setState(state)
}
