package redis

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/dobyte/due/v2/locate"
	"github.com/dobyte/due/v2/log"
	"github.com/redis/go-redis/v9"
)

//go:embed bind_node_if_absent.lua
var _bindNodeIfAbsentSource string

var _bindNodeIfAbsentScript = redis.NewScript(_bindNodeIfAbsentSource)

// BindNodeIfAbsent 在 UID 尚未绑定该服务时原子建立绑定，返回实际宿主。
// 已有绑定不被覆盖；只由首次写入者发布与 BindNode 相同的位置通知。
// 此方法不判断节点存活，不提供迁移或跨节点 Actor 执行互斥。
// 写入错误可能表示结果未知，调用方不能据此假定没有建立绑定。
func (l *Locator) BindNodeIfAbsent(ctx context.Context, uid int64, name, nid string) (string, error) {
	if l.err != nil {
		return "", l.err
	}
	key := fmt.Sprintf(userNodeKey, l.opts.prefix, uid)
	result, err := _bindNodeIfAbsentScript.Run(ctx, l.opts.client, []string{key}, name, nid).StringSlice()
	if err != nil {
		return "", err
	}
	if result[1] == "1" {
		// 与原 BindNode 一致：广播失败不撤销已经成功的权威写入。
		if err := l.broadcast(ctx, locate.BindNode, uid, nid, name); err != nil {
			log.Errorf("location event broadcast failed: %v", err)
		}
	}
	return result[0], nil
}
