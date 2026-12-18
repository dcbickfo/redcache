package redcache

import (
	"context"
	"errors"
	"time"
)

func (rca *cacheAside) emitCacheHits(n int) {
	if rca.metricsEnabled && n > 0 {
		rca.metrics.CacheHits(int64(n))
	}
}

func (rca *cacheAside) emitCacheMisses(n int) {
	if rca.metricsEnabled && n > 0 {
		rca.metrics.CacheMisses(int64(n))
	}
}

func (rca *cacheAside) emitLockWaitDuration(d time.Duration) {
	if rca.metricsEnabled {
		rca.metrics.LockWaitDuration(d)
	}
}

func (rca *cacheAside) emitLoaderDuration(d time.Duration) {
	if rca.metricsEnabled {
		rca.metrics.LoaderDuration(d)
	}
}

func (rca *cacheAside) emitLoaderErrors(n int) {
	if rca.metricsEnabled && n > 0 {
		rca.metrics.LoaderErrors(int64(n))
	}
}

func (rca *cacheAside) emitRedisError(op string) {
	if rca.metricsEnabled {
		rca.metrics.RedisError(op)
	}
}

// emitRedisCmdError reports a failed Redis command unless it failed because
// the caller canceled its context. Such a failure cannot be attributed to
// Redis.
func (rca *cacheAside) emitRedisCmdError(ctx context.Context, op string, err error) {
	if callerCanceled(ctx, err) {
		return
	}
	rca.emitRedisError(op)
}

// callerCanceled reports whether err is the cancellation of ctx. A passed
// deadline does not qualify: the client dials and waits for replies under ctx,
// so a deadline error can come from a slow or unreachable Redis.
func callerCanceled(ctx context.Context, err error) bool {
	return errors.Is(ctx.Err(), context.Canceled) && errors.Is(err, context.Canceled)
}

func (rca *cacheAside) emitLockContended(n int) {
	if rca.metricsEnabled && n > 0 {
		rca.metrics.LockContended(int64(n))
	}
}

func (rca *cacheAside) emitRefreshTriggered(n int) {
	if rca.metricsEnabled && n > 0 {
		rca.metrics.RefreshTriggered(int64(n))
	}
}

func (rca *cacheAside) emitRefreshSkipped(n int) {
	if rca.metricsEnabled && n > 0 {
		rca.metrics.RefreshSkipped(int64(n))
	}
}

func (rca *cacheAside) emitRefreshDropped(n int) {
	if rca.metricsEnabled && n > 0 {
		rca.metrics.RefreshDropped(int64(n))
	}
}

func (rca *cacheAside) emitLockLost(key string) {
	if rca.metricsEnabled {
		rca.metrics.LockLost(key)
	}
}

func (rca *cacheAside) emitRefreshError(key string) {
	if rca.metricsEnabled {
		rca.metrics.RefreshError(key)
	}
}

func (rca *cacheAside) emitRefreshPanicked(key string) {
	if rca.metricsEnabled {
		rca.metrics.RefreshPanicked(key)
	}
}

func (rca *cacheAside) emitInvalidationError() {
	if rca.metricsEnabled {
		rca.metrics.InvalidationError()
	}
}
