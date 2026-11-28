package gate

import "sync"

const bindingShardNum = 256

// bindingShard 只保护锁条目的取得和回收；不在该锁内执行远端 I/O。
type bindingShard struct {
	mu      sync.Mutex
	entries map[int64]*bindingLock
	_       [48]byte
}

// bindingLock 串行化一个 ID 的控制操作；refs 由 shard.mu 保护，retained 由 mu 保护。
// 不同 UID 即便落在同一分片，也不会在等待 Locator 时互相阻塞。
type bindingLock struct {
	mu       sync.Mutex
	refs     int
	retained int
	shard    *bindingShard
	id       int64
	_        [24]byte
}

// bindingLocks 按 ID 取得控制锁；无进行中操作且无保留资格时回收条目。
// 只用于接入/解绑，不参与逐帧收发。
type bindingLocks struct {
	locks [bindingShardNum]bindingShard
}

func (l *bindingLocks) lock(id int64) *bindingLock {
	shard := &l.locks[uint64(id)&(bindingShardNum-1)]
	shard.mu.Lock()
	if shard.entries == nil {
		shard.entries = make(map[int64]*bindingLock)
	}
	entry := shard.entries[id]
	if entry == nil {
		entry = &bindingLock{shard: shard, id: id}
		shard.entries[id] = entry
	}
	entry.refs++
	shard.mu.Unlock()
	entry.mu.Lock()
	return entry
}

func (l *bindingLock) unlock() {
	l.mu.Unlock()
	l.shard.mu.Lock()
	l.refs--
	// refs 为零时没有持有或等待 mu 的调用，才可检查资格并移除条目。
	if l.refs == 0 && l.retained == 0 {
		delete(l.shard.entries, l.id)
	}
	l.shard.mu.Unlock()
}
