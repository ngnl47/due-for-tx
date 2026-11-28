package gate

import (
	"context"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
)

// PushHandler 在 Gate 查找物理连接前处理原生单播下行，可用于逻辑会话邮箱。
//
// 返回 false, nil 表示未处理，继续原生发送；true, nil 表示已接管；非 nil 错误
// 表示拒绝，均不回退原生发送，也不触发原生缺失用户解绑。接管者同时负责 disconnect
// 的关闭语义。接管成功不代表客户端已收到消息，亦不改变发送方 Ack=false 的语义。
//
// buf 是已封包消息，仅在回调期间只读借用：不得修改、Release、Delay 或异步持有。
// 需要保留时须复制字节。Gate 在接管或拒绝后释放 buf，未处理则交给原生路径释放。
// 回调可能并发执行，应保证自身状态同步；只完成本地处理，不等待客户端消费。
type PushHandler func(ctx context.Context, kind cluster.Session, target int64, disconnect bool, buf buffer.Buffer) (handled bool, err error)

// WithPushHandler 设置单播委托；nil 保持原生行为。广播、频道发布和多目标直达组播走 BatchPushHandler；
// 原生降为单播的组播仍经过此入口。
// Gate 已关闭时直接拒绝，不调用委托。该选项不新增会话、路由或网络协议。
func WithPushHandler(handler PushHandler) Option {
	return func(o *options) { o.pushHandler = handler }
}
