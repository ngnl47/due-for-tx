package gate

import (
	"context"
	"fmt"

	"github.com/dobyte/due/v2/cluster"
	"github.com/dobyte/due/v2/core/buffer"
	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/log"
	"github.com/dobyte/due/v2/network"
)

// BatchOperation 指定原生批量收件方式，不改变跨 Gate 分发规则。
type BatchOperation string

const (
	BatchMulticast BatchOperation = "multicast"
	BatchBroadcast BatchOperation = "broadcast"
	BatchPublish   BatchOperation = "publish"
)

// BatchPushRequest 描述本 Gate 的批量下行；Publish 使用 Channel，其余使用 Kind。
// Targets 仅用于 Multicast。切片只读借用，不得修改或异步持有。
type BatchPushRequest struct {
	Operation  BatchOperation
	Kind       cluster.Session
	Targets    []int64
	Channel    string
	Disconnect bool
}

// BatchRecipient 是原生收件连接的只读快照，不包含可操作的连接对象。
type BatchRecipient struct{ CID, UID int64 }

// BatchPushResult 记录委托接纳数及已接管的原生 CID。
// HandledCIDs 必须包含拒绝的受管连接，防止绕过邮箱回退原生发送；
// Accepted 可以包含短断会话，不能由 HandledCIDs 数量推导。
type BatchPushResult struct {
	Accepted    int64
	HandledCIDs []int64
}

// BatchPushHandler 为本 Gate 的批量下行补充逻辑会话收件人。
// candidates 是原生物理收件快照；委托可按 request 选择短断会话。
// buf 遵循 PushHandler 的只读借用契约；保留消息时每批复制一次，可供多个邮箱共享。
// 返回错误不回滚已接纳项，也不允许已接管 CID 回退；其余 CID 继续原生发送。
// Ack=true 的返回计数为本地接纳数，不是客户端确认；部分成功沿用 Due 语义并记录错误。
// 回调可能并发执行，不等待客户端消费，亦不得调用相同 Gate 的发送入口递归分派。
type BatchPushHandler func(context.Context, BatchPushRequest, []BatchRecipient, buffer.Buffer) (BatchPushResult, error)

// WithBatchPushHandler 设置批量下行委托；nil 保留原生路径。单收件组播可能走 PushHandler。
func WithBatchPushHandler(handler BatchPushHandler) Option {
	return func(o *options) { o.batchPushHandler = handler }
}

// SubscriptionRequest 描述订阅变更。Targets 按 Kind 解释，只读借用。
// Unsubscribe=false 建立订阅，true 取消；SID 生命周期由委托所有者管理。
type SubscriptionRequest struct {
	Kind        cluster.Session
	Targets     []int64
	Channel     string
	Unsubscribe bool
}

// SubscriptionHandler 返回已接管的目标 ID（按请求 Kind），包括拒绝的旧身份。
// 只有剩余目标进入原生物理连接订阅。错误可与部分成功并存，调用方不得整体重投。
// 带 CID 的控制应校验该 CID 仍对应当前接入；UID 控制表示操作当前用户会话。
type SubscriptionHandler func(context.Context, SubscriptionRequest) (handled []int64, err error)

// WithSubscriptionHandler 设置订阅控制委托；nil 保留原生订阅与断链清理。
func WithSubscriptionHandler(handler SubscriptionHandler) Option {
	return func(o *options) { o.subscriptionHandler = handler }
}

func (p *provider) batchPush(ctx context.Context, r BatchPushRequest, buf buffer.Buffer) (int64, error) {
	conns, err := p.gate.session.batchConnections(r)
	if err != nil {
		buf.Release()
		return 0, err
	}
	total := 0
	for _, group := range conns {
		total += len(group)
	}
	handler := p.gate.opts.batchPushHandler
	if handler == nil {
		n, err := p.gate.session.doBatchPush(r.Disconnect, buf, total, conns...)
		return finishBatch(n, err, p.gate.opts.messageFailure)
	}
	candidates := make([]BatchRecipient, 0, total)
	for _, group := range conns {
		for _, c := range group {
			candidates = append(candidates, BatchRecipient{CID: c.ID(), UID: c.UID()})
		}
	}
	result, delegatedErr := handler(ctx, r, candidates, buf)
	handled := make(map[int64]struct{}, len(result.HandledCIDs))
	for _, id := range result.HandledCIDs {
		handled[id] = struct{}{}
	}
	remaining := make([]network.Conn, 0, total)
	index := 0
	for _, group := range conns {
		for _, c := range group {
			if _, ok := handled[candidates[index].CID]; !ok {
				remaining = append(remaining, c)
			}
			index++
		}
	}
	// 原缓冲只交还一次；零个原生收件人时 doBatchPush 也负责释放。
	native, nativeErr := p.gate.session.doBatchPush(r.Disconnect, buf, len(remaining), remaining)
	return finishBatch(result.Accepted+native, batchErrors(delegatedErr, nativeErr), p.gate.opts.messageFailure)
}

// finishBatch 一批仅观察一次部分失败。已有接纳时仍只返回接纳数，避免整批重投。
func finishBatch(accepted int64, err error, observe func(cluster.MessageFailure)) (int64, error) {
	if err == nil {
		return accepted, nil
	}
	if accepted == 0 {
		if observe != nil {
			observe(cluster.MessageBatch)
		}
		return 0, err
	}
	if observe != nil {
		observe(cluster.MessagePartial)
	} else {
		log.Warnf("批量下行部分失败 accepted=%d err=%v", accepted, err)
	}
	return accepted, nil
}

func (p *provider) subscription(ctx context.Context, r SubscriptionRequest) error {
	if len(r.Targets) == 0 {
		return nil
	}
	if r.Kind != cluster.Conn && r.Kind != cluster.User {
		return errors.ErrInvalidSessionKind
	}
	var delegatedErr error
	if handler := p.gate.opts.subscriptionHandler; handler != nil {
		handled, err := handler(ctx, r)
		delegatedErr = err
		excluded := make(map[int64]struct{}, len(handled))
		for _, id := range handled {
			excluded[id] = struct{}{}
		}
		remaining := make([]int64, 0, len(r.Targets))
		for _, id := range r.Targets {
			if _, ok := excluded[id]; !ok {
				remaining = append(remaining, id)
			}
		}
		r.Targets = remaining
	}
	var err error
	if r.Unsubscribe {
		err = p.gate.session.unsubscribe(r.Kind, r.Targets, r.Channel)
	} else {
		err = p.gate.session.subscribe(r.Kind, r.Targets, r.Channel)
	}
	return batchErrors(delegatedErr, err)
}

// batchErrors 保留委托与原生路径的独立失败，便于调用者按原因检查。
func batchErrors(first, second error) error {
	if first == nil {
		return second
	}
	if second == nil {
		return first
	}
	return fmt.Errorf("委托: %w; 原生: %w", first, second)
}
