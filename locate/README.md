# Locator 用户定位

Locator 保持 Due 原生 `uid int64`、逻辑服务名和 NID 契约。它存储绑定、发布变化，不负责 Actor 创建、成员存活判定或故障迁移。不同应用可使用 Redis Locator 原生 WithPrefix 隔离目录；同一应用复用启动时创建的 Locator，不按请求创建目录。

```text
locate/
├── locator.go                # 原生 UID Locator、Watcher、Event.UID
└── redis/
    ├── locator.go            # Gate String、Node Hash、条件解绑及事件发布
    ├── bind_node.go          # BindNodeIfAbsent 原子首次绑定
    ├── bind_node_if_absent.lua
    ├── watcher.go            # 共享订阅、变化通知与关闭
    └── namespace_test.go     # 前缀/服务隔离、完整 int64 与 Watch 回归
```

## 调用方式

```go
// 在启动时构造并复用；目录的生命周期归调用方。
users := redis.NewLocator(redis.WithClient(client), redis.WithDB(db), redis.WithPrefix("app/users"))

err := users.BindGate(ctx, uid, gid)
nid, err := users.LocateNode(ctx, uid, "game")
actualNID, err := users.BindNodeIfAbsent(ctx, uid, "game", candidateNID)
// 后续必须使用 actualNID，而不是自行选中的 candidateNID。
```

原生 `locate.Locator` 使用 UID 接口。`BindNodeIfAbsent` 是 Redis 实现上的独立扩展，不要求其他后端实现。它只在缺失时写入，返回实际宿主；写入错误可能表示结果未知，不能据此假定未绑定。`BindNode` 保留显式覆盖，`UnbindGate/UnbindNode` 保留按旧 GID/NID 条件删除的契约。

## 存储、通知与关闭

```text
调用方            Redis Locator              Redis                 观察方
  │ Bind(uid,...)       │                       │                      │
  ├───────────────────→│ SET/HSET 或首次绑定 Lua │                      │
  │                    ├──────────────────────→│                      │
  │                    │ 发布 Event{UID,...}    │                      │
  │                    ├──────────────────────→│──Pub/Sub────────────→│
  │←────返回───────────┤                       │                      │
```

- Gate 键：`<prefix>:locate:user:<uid>:gate`，String 存 GID。
- Node 键：`<prefix>:locate:user:<uid>:node`，Hash 的 field 是服务名、value 是 NID。
- 两个前缀中的同值 UID 互不覆盖；相同目录中的不同服务名互不覆盖。业务分组规则由调用方决定，不写入 Due。
- Event 使用原生 `uid` 字段；`InsKind` 区分 gate/node，`InsName` 表示服务名。Watch 按实例类别筛选，通知渠道仍由前缀与 DB 隔离。
- 绑定写入与 Pub/Sub 通知不是一个事务。首次绑定只有获胜写入者广播；通知失败只记录日志，不撤销已成功绑定。Watch 不承诺历史补放。
- 保留取消订阅修复：最后一个 Watcher.Stop 或 Locator.Close 会关闭当前 Redis PubSub，使阻塞读取退出。注入的 Redis 客户端仍归调用方关闭。

## 保留绑定的正常关闭

原生 Node.Close 等待本节点用户绑定，默认需要业务解除绑定。若上层采用“正常退出确认后由后续访问按需解绑”，可在 Hang 阶段调用 `Proxy.ReleaseNodeBindings()`，仅释放本地绑定等待。调用前须关闭业务准入，不能在运行中使用；不可恢复成 Work。释放本地绑定计数不表示已完成写回或允许接管。上层等待完整 Close 返回后再最终写回、确认退出，不能用 Destroy 跳过等待。重复调用和迟到绑定通知不再增加等待，Actor 与异步任务仍由原计数负责。

该入口不扫描 Redis、不删除绑定、不登记退出确认，也不处理异常节点接管。观察方遗漏 Pub/Sub 时，可复用 `Proxy.UnbindNode(ctx, uid, name, oldNID)` 同时条件删除权威旧绑定和本机旧缓存，再由原生定位读取新归属；条件不匹配不会删除新绑定。采用什么退出确认策略仍由上层决定。
