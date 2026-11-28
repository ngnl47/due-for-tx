package etcd

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dobyte/due/v2/errors"
	"github.com/dobyte/due/v2/log"
	"github.com/dobyte/due/v2/registry"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// registrar is a service registrar.
//
// It registers and deregisters service instances and keeps the lease bound to the service key
// alive through a keepalive goroutine.
type registrar struct {
	registry *Registry          // Service registry
	insID    string             // Service instance ID
	ctx      context.Context    // Keepalive context
	cancel   context.CancelFunc // Keepalive cancel function
	kv       clientv3.KV        // KV client
	lease    clientv3.Lease     // Lease client
	leaseID  clientv3.LeaseID   // Currently effective lease ID
	mu       sync.Mutex         // Guards ctx, cancel and leaseID
	stopped  atomic.Bool        // Whether the registrar has stopped
	wg       sync.WaitGroup     // Waits for the keepalive goroutine to exit
}

// newRegistrar returns a new service registrar for the given registry and instance ID.
func newRegistrar(registry *Registry, insID string) *registrar {
	r := &registrar{}
	r.kv = clientv3.NewKV(registry.opts.client)
	r.insID = insID
	r.lease = clientv3.NewLease(registry.opts.client)
	r.registry = registry

	return r
}

// register registers a service instance.
//
// It serializes the instance, writes it to etcd with a bound lease and then starts a keepalive
// goroutine for that lease. Registering the same instance again revokes the previous lease and
// rebuilds the keepalive stream.
func (r *registrar) register(ctx context.Context, ins *registry.ServiceInstance) error {
	if r.stopped.Load() {
		return errors.ErrIllegalOperation
	}

	value, err := marshal(ins)
	if err != nil {
		return err
	}

	key := fmt.Sprintf("/%s/%s/%s", r.registry.opts.namespace, ins.Name, ins.ID)

	leaseID, err := r.put(ctx, key, value)
	if err != nil {
		return err
	}

	r.mu.Lock()

	if r.stopped.Load() {
		r.mu.Unlock()
		r.revoke(context.Background(), leaseID)
		return errors.ErrIllegalOperation
	}

	oldCancel := r.cancel
	oldLeaseID := r.leaseID
	keepaliveCtx, cancel := context.WithCancel(r.registry.ctx)
	r.ctx, r.cancel = keepaliveCtx, cancel
	r.leaseID = leaseID
	r.wg.Go(func() { r.keepalive(keepaliveCtx, leaseID, key, value) })
	r.mu.Unlock()

	if oldCancel != nil {
		oldCancel()
	}

	if oldLeaseID != 0 {
		r.revoke(context.Background(), oldLeaseID)
	}

	return nil
}

// stop 停止续租并释放注册资源。显式注销先删除成员键，再用同一期限撤销租约。
// 两种摘除操作只需一项得到确认。Registry.Close 只做租约清理。
func (r *registrar) stop(ctx context.Context, ins *registry.ServiceInstance) error {
	if !r.stopped.CompareAndSwap(false, true) {
		return errors.ErrIllegalOperation
	}
	defer r.registry.registrars.Delete(r.insID)

	r.mu.Lock()
	cancel := r.cancel
	r.cancel = nil
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	r.wg.Wait()
	defer func() {
		if err := r.lease.Close(); err != nil {
			log.Warnf("close lease failed: %v", err)
		}
	}()

	var deleteErr error
	if ins != nil {
		key := fmt.Sprintf("/%s/%s/%s", r.registry.opts.namespace, ins.Name, ins.ID)
		_, deleteErr = r.kv.Delete(ctx, key)
		if deleteErr != nil {
			log.Warnf("etcd deregister delete %s failed: %v", key, deleteErr)
		}
	}

	if r.leaseID == 0 {
		return deleteErr
	}
	revokeErr := r.revoke(ctx, r.leaseID)
	if deleteErr != nil && revokeErr != nil {
		return fmt.Errorf("delete member: %w; revoke lease: %w", deleteErr, revokeErr)
	}
	return nil
}

// put writes the key-value pair to etcd and returns the newly granted lease ID.
func (r *registrar) put(ctx context.Context, key, value string) (clientv3.LeaseID, error) {
	res, err := r.lease.Grant(ctx, int64(r.registry.opts.leaseTTL.Seconds()))
	if err != nil {
		return 0, err
	}

	if _, err = r.kv.Put(ctx, key, value, clientv3.WithLease(res.ID)); err != nil {
		r.revoke(ctx, res.ID)
		return 0, err
	}

	return res.ID, nil
}

// revoke 撤销指定租约，等待上限取调用方剩余期限与 Registry 超时中的较短者。
func (r *registrar) revoke(ctx context.Context, leaseID clientv3.LeaseID) error {
	ctx, cancel := context.WithTimeout(ctx, r.registry.opts.timeout)
	defer cancel()

	_, err := r.lease.Revoke(ctx, leaseID)
	if err != nil {
		log.Warnf("revoke lease %d failed: %v", leaseID, err)
	}
	return err
}

// keepalive keeps the service lease alive.
//
// When the keepalive stream breaks, it re-registers the service and rebuilds the stream instead of
// deregistering it on a transient network failure. The rebuild backoff (minRetryDelay to
// maxRetryDelay) is maintained across rounds by this goroutine: the backoff is only reset when the
// previous stream stayed alive for at least stableDuration, which prevents a frequently dying
// stream from repeatedly resetting the backoff. It exits only when the registration is stopped or
// superseded.
func (r *registrar) keepalive(ctx context.Context, leaseID clientv3.LeaseID, key, value string) {
	var (
		ok    bool
		delay = minRetryDelay
		start time.Time // Establishment time of the current keepalive stream, used for the stability check
	)

	chKA, err := r.lease.KeepAlive(ctx, leaseID)
	ok = err == nil
	if ok {
		// The first keepalive stream was established successfully; record the time so that the
		// stability of this stream can be evaluated when it breaks.
		start = time.Now()
	}

	for {
		if !ok {
			// The keepalive stream broke; re-register and rebuild the stream.
			if chKA, ok, delay = r.renew(ctx, key, value, delay); !ok {
				return
			}
			start = time.Now()
			continue
		}

		select {
		case _, ok = <-chKA:
			if !ok {
				if ctx.Err() != nil {
					return
				}

				// Adjust the rebuild backoff according to how long the previous keepalive stream
				// lived:
				// - Alive for at least stableDuration: the link is healthy, so reset the backoff to
				//   recover quickly.
				// - Died shortly after being established: the link is unstable, so use exponential
				//   backoff to avoid busy spinning.
				if time.Since(start) >= stableDuration {
					delay = minRetryDelay
				} else {
					delay = min(delay*2, maxRetryDelay)
				}
				continue
			}
		case <-ctx.Done():
			return
		}
	}
}

// renew re-registers the service and rebuilds the keepalive stream.
//
// It retries with exponential backoff capped at maxRetryDelay until the re-registration succeeds or
// the current registration is stopped or superseded. The starting delay is passed in by the caller
// and the latest interval is returned, so that the backoff state carries across rounds instead of
// being lost when keepalive streams frequently die early.
func (r *registrar) renew(ctx context.Context, key, value string, delay time.Duration) (<-chan *clientv3.LeaseKeepAliveResponse, bool, time.Duration) {
	var chKA <-chan *clientv3.LeaseKeepAliveResponse

	for {
		if r.stopped.Load() {
			return nil, false, delay
		}

		select {
		case <-ctx.Done():
			return nil, false, delay
		case <-time.After(delay):
		}

		// Confirm before putting that the registration is still maintained by this goroutine, so
		// that a late write does not overwrite the key of a new registration after the current one
		// was stopped or superseded while waiting for the backoff.
		r.mu.Lock()
		if r.stopped.Load() || r.ctx != ctx {
			r.mu.Unlock()
			return nil, false, delay
		}
		r.mu.Unlock()

		tctx, tcancel := context.WithTimeout(ctx, r.registry.opts.timeout)
		newLeaseID, err := r.put(tctx, key, value)
		tcancel()
		if err == nil {
			if chKA, err = r.lease.KeepAlive(ctx, newLeaseID); err != nil {
				r.revoke(ctx, newLeaseID)
			}
		}

		if err != nil {
			delay = min(delay*2, maxRetryDelay)
			log.Warnf("etcd re-register failed, will retry after %v, err: %v", delay, err)
			continue
		}

		// Re-registration succeeded; make sure the registration is still maintained by this
		// goroutine before committing the new lease.
		r.mu.Lock()
		if r.stopped.Load() || r.ctx != ctx {
			r.mu.Unlock()
			r.revoke(ctx, newLeaseID)
			return nil, false, delay
		}

		oldLeaseID := r.leaseID
		r.leaseID = newLeaseID
		r.mu.Unlock()

		if oldLeaseID != 0 {
			r.revoke(ctx, oldLeaseID)
		}

		return chKA, true, delay
	}
}
