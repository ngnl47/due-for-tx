package gate

import (
	"context"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/errors"
)

// RetainUserBinding 为 uid 保留一份本 Gate 归属资格，返回释放函数。
//
// 调用方应在绑定物理连接前为逻辑会话取得资格，并在逻辑会话结束时释放，短断不释放。
// 本方法不写 Locator、不创建会话、不使用户在线，也不延长 Gate 进程寿命；原生 Bind
// 仍负责建立 UID→Gate。未取得资格的用户保持原生断线清理行为。
//
// 释放可并发、可重复调用，只归还一次资格；成功后重复调用不再访问 Locator。
// 最后一份资格释放且无在线连接时按当前 Gate ID 条件解绑；错误返回调用方，可再次
// 调用释放函数重试。旧释放不扣减新资格。
// 调用方应在关闭 Locator 前完成释放；进程崩溃不承诺自动删除远端归属。
func (g *Gate) RetainUserBinding(uid int64) (func(context.Context) error, error) {
	if uid <= 0 {
		return nil, errors.ErrInvalidArgument
	}
	lock := g.userBindings.lock(uid)
	if g.isShut() {
		lock.unlock()
		return nil, errors.ErrGateShutdown
	}
	lock.retained++
	lock.unlock()
	released, finished := false, false // 由同一 UID 锁保护；只重试失败的解绑。
	return func(ctx context.Context) error {
		lock := g.userBindings.lock(uid)
		defer lock.unlock()
		if finished {
			return nil
		}
		if !released {
			lock.retained--
			released = true
		}
		err := g.cleanupUserBinding(ctx, uid, lock)
		finished = err == nil
		return err
	}, nil
}

// cleanupUserBinding 在调用方持有 UID 锁时清理无物理/逻辑所有者的归属。
// 原生 Bind 的位置写入也持有同一锁，避免迟到删除清掉同 Gate 的新绑定。
func (g *Gate) cleanupUserBinding(ctx context.Context, uid int64, lock *bindingLock) error {
	if online, _ := g.session.has(cluster.User, uid); online || lock.retained > 0 {
		return nil
	}
	return g.proxy.cleanupGate(ctx, 0, uid)
}
