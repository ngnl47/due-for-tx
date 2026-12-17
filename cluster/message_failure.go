package cluster

// MessageFailure 表示本端观察到的消息失败原因，不携带用户、路由或错误原文。
type MessageFailure string

const (
	MessageShutdown MessageFailure = "shutdown"      // 本端已关闭
	MessageUnpack   MessageFailure = "unpack"        // 消息头解析失败
	MessageRoute    MessageFailure = "route"         // 路由未注册
	MessageEndpoint MessageFailure = "endpoint"      // 找不到投递目标
	MessageDelivery MessageFailure = "delivery"      // Gate 其他投递错误
	MessageBatch    MessageFailure = "batch"         // 整批下行失败，无接纳
	MessagePartial  MessageFailure = "batch_partial" // 同一批次有接纳也有失败
	MessageUID      MessageFailure = "uid"           // 有状态路由缺少用户身份
	MessageLocate   MessageFailure = "locate"        // 查询绑定失败
	MessageSession  MessageFailure = "session"       // 绑定不属于本节点
	MessageEnqueue  MessageFailure = "enqueue"       // 写入 Node 路由队列失败
)
