package redcache_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"

	"github.com/dcbickfo/redcache"
)

const ctxErrKey = "read:{3560}" // Slot zero matches the fake client's zero-value builder.

// ctxErrOp runs one cache operation against a fake client whose failing
// command returns reply. wantOp is the RedisError op that command reports.
type ctxErrOp struct {
	name   string
	wantOp string
	client func(reply, redisNil rueidis.RedisResult) *redcache.ReadTestClient
	run    func(ctx context.Context, cache *redcache.Cache) error
}

func ctxErrOps(t *testing.T) []ctxErrOp {
	t.Helper()
	cachedFails := func(reply, _ rueidis.RedisResult) *redcache.ReadTestClient {
		return &redcache.ReadTestClient{Cached: []rueidis.RedisResult{reply}}
	}
	// The cached read misses, so the operation goes on to the failing command.
	commandFails := func(reply, redisNil rueidis.RedisResult) *redcache.ReadTestClient {
		return &redcache.ReadTestClient{
			Cached: []rueidis.RedisResult{redisNil},
			Single: reply,
			Plain:  []rueidis.RedisResult{reply},
		}
	}
	loader := func(context.Context, string) (string, error) {
		t.Error("loader must not run when a Redis command fails first")
		return "", nil
	}
	multiLoader := func(context.Context, []string) (map[string]string, error) {
		t.Error("loader must not run when a Redis command fails first")
		return nil, nil
	}
	return []ctxErrOp{
		{"Peek read", "read", cachedFails, func(ctx context.Context, c *redcache.Cache) error {
			_, _, err := c.Peek[string, string](ctx, time.Minute, ctxErrKey)
			return err
		}},
		{"Get read", "read", cachedFails, func(ctx context.Context, c *redcache.Cache) error {
			_, err := c.Get(ctx, time.Minute, ctxErrKey, loader)
			return err
		}},
		{"Get lock", "lock", commandFails, func(ctx context.Context, c *redcache.Cache) error {
			_, err := c.Get(ctx, time.Minute, ctxErrKey, loader)
			return err
		}},
		{"GetMulti read", "read", cachedFails, func(ctx context.Context, c *redcache.Cache) error {
			_, err := c.GetMulti(ctx, time.Minute, []string{ctxErrKey}, multiLoader)
			return err
		}},
		{"GetMulti lock", "lock", commandFails, func(ctx context.Context, c *redcache.Cache) error {
			_, err := c.GetMulti(ctx, time.Minute, []string{ctxErrKey}, multiLoader)
			return err
		}},
		{"Set read", "read", cachedFails, func(ctx context.Context, c *redcache.Cache) error {
			return c.Set(ctx, time.Minute, ctxErrKey, loader)
		}},
		{"Set lock", "lock", commandFails, func(ctx context.Context, c *redcache.Cache) error {
			return c.Set(ctx, time.Minute, ctxErrKey, loader)
		}},
		{"ForceSet", "set", commandFails, func(ctx context.Context, c *redcache.Cache) error {
			return c.ForceSet(ctx, time.Minute, ctxErrKey, "v")
		}},
		{"ForceSetMulti", "set", commandFails, func(ctx context.Context, c *redcache.Cache) error {
			return c.ForceSetMulti(ctx, time.Minute, map[string]string{ctxErrKey: "v"})
		}},
		{"Del", "del", commandFails, func(ctx context.Context, c *redcache.Cache) error {
			return c.Del(ctx, ctxErrKey)
		}},
		{"DelMulti", "del", commandFails, func(ctx context.Context, c *redcache.Cache) error {
			return c.DelMulti(ctx, []string{ctxErrKey})
		}},
		{"Touch", "touch", commandFails, func(ctx context.Context, c *redcache.Cache) error {
			return c.Touch(ctx, time.Minute, ctxErrKey)
		}},
		{"TouchMulti", "touch", commandFails, func(ctx context.Context, c *redcache.Cache) error {
			return c.TouchMulti(ctx, time.Minute, []string{ctxErrKey})
		}},
	}
}

func canceledCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

func expiredCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	t.Cleanup(cancel)
	return ctx
}

// dialTimeoutErr returns the error net reports for a connect that timed out.
// It matches context.DeadlineExceeded.
func dialTimeoutErr(t *testing.T) error {
	t.Helper()
	// The deadline has passed before the dialer tries the address, so nothing is sent.
	conn, err := (&net.Dialer{Deadline: time.Now().Add(-time.Second)}).DialContext(t.Context(), "tcp", "127.0.0.1:1")
	if conn != nil {
		_ = conn.Close()
	}
	require.ErrorIs(t, err, context.DeadlineExceeded)
	return err
}

func openMetricsTestCache(t *testing.T, client *redcache.ReadTestClient) (*redcache.Cache, *capturingMetrics) {
	t.Helper()
	metrics := &capturingMetrics{}
	conn, err := redcache.Open(rueidis.ClientOption{InitAddress: addr},
		redcache.WithMetrics(metrics),
		redcache.WithClientBuilder(func(rueidis.ClientOption) (rueidis.Client, error) {
			return client, nil
		}),
	)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	return redcache.New(conn, redcache.StringCodec{}), metrics
}

func (m *capturingMetrics) ops() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string{}, m.redisErrOps...)
}

// A command that fails because the caller canceled its context is not a
// Redis failure, so RedisError must not fire for it.
func TestRedisError_SkipsCallerCancel(t *testing.T) {
	t.Parallel()

	reply := redcache.RedisResultForTest(t, rueidis.RedisMessage{}, context.Canceled)
	redisNil := redcache.RedisResultForTest(t, redcache.RedisMessageForTest(t, '_', 0, nil), nil)
	for _, op := range ctxErrOps(t) {
		t.Run(op.name, func(t *testing.T) {
			t.Parallel()
			cache, metrics := openMetricsTestCache(t, op.client(reply, redisNil))

			err := op.run(canceledCtx(t), cache)

			require.ErrorIs(t, err, context.Canceled)
			require.Empty(t, metrics.ops())
		})
	}
}

// Everything else stays counted: a passed deadline (the client dials and waits
// under the caller's context, so Redis may be the cause), a cancellation that
// is not the caller's, and a Redis failure that arrives on a canceled context.
func TestRedisError_CountsRedisFailures(t *testing.T) {
	t.Parallel()

	const serverError = "OOM command not allowed"
	liveCtx := func(t *testing.T) context.Context { return t.Context() }
	errReply := func(err error) rueidis.RedisResult {
		return redcache.RedisResultForTest(t, rueidis.RedisMessage{}, err)
	}
	dialErr := dialTimeoutErr(t)
	cases := []struct {
		name  string
		ctx   func(*testing.T) context.Context
		reply rueidis.RedisResult
	}{
		{"deadline passed", expiredCtx, errReply(context.DeadlineExceeded)},
		{"dial timeout on a passed deadline", expiredCtx, errReply(dialErr)},
		{"dial timeout on a live context", liveCtx, errReply(dialErr)},
		{"dial timeout on a canceled context", canceledCtx, errReply(dialErr)},
		{"canceled error on a live context", liveCtx, errReply(context.Canceled)},
		{"canceled error on a passed deadline", expiredCtx, errReply(context.Canceled)},
		{
			"server error on a canceled context",
			canceledCtx,
			redcache.RedisResultForTest(t, redcache.RedisMessageForTest(t, '-', uint64(len(serverError)), []byte(serverError)), nil),
		},
	}
	redisNil := redcache.RedisResultForTest(t, redcache.RedisMessageForTest(t, '_', 0, nil), nil)
	for _, tc := range cases {
		for _, op := range ctxErrOps(t) {
			t.Run(tc.name+"/"+op.name, func(t *testing.T) {
				t.Parallel()
				cache, metrics := openMetricsTestCache(t, op.client(tc.reply, redisNil))

				err := op.run(tc.ctx(t), cache)

				require.Error(t, err)
				require.Equal(t, []string{op.wantOp}, metrics.ops())
			})
		}
	}
}

// The fallback retry is counted as an attempt even when it is canceled, but
// the canceled retry itself is not a read failure.
func TestRedisError_CanceledFallbackCountsOnlyTheAttempt(t *testing.T) {
	t.Parallel()

	abort := redcache.RedisResultForTest(t, rueidis.RedisMessage{}, rueidis.ErrDoCacheAborted)
	canceled := redcache.RedisResultForTest(t, rueidis.RedisMessage{}, context.Canceled)
	newClient := func() *redcache.ReadTestClient {
		return &redcache.ReadTestClient{
			ClientMode: rueidis.ClientModeCluster,
			Cached:     []rueidis.RedisResult{abort},
			Plain:      []rueidis.RedisResult{canceled},
			Single:     canceled,
		}
	}

	t.Run("Peek", func(t *testing.T) {
		t.Parallel()
		cache, metrics := openMetricsTestCache(t, newClient())
		_, _, err := cache.Peek[string, string](canceledCtx(t), time.Minute, ctxErrKey)
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, []string{"read_fallback"}, metrics.ops())
	})
	t.Run("GetMulti", func(t *testing.T) {
		t.Parallel()
		cache, metrics := openMetricsTestCache(t, newClient())
		_, err := cache.GetMulti(canceledCtx(t), time.Minute, []string{ctxErrKey}, unexpectedReadLoader(t))
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, []string{"read_fallback"}, metrics.ops())
	})
}

func TestCallerCanceled(t *testing.T) {
	t.Parallel()

	live := t.Context()
	canceled := canceledCtx(t)
	expired := expiredCtx(t)
	serverErr := errors.New("OOM command not allowed")
	cases := []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{"live ctx, canceled error", live, context.Canceled, false},
		{"live ctx, deadline error", live, context.DeadlineExceeded, false},
		{"live ctx, dial timeout", live, dialTimeoutErr(t), false},
		{"canceled ctx, canceled error", canceled, context.Canceled, true},
		{"canceled ctx, wrapped canceled error", canceled, fmt.Errorf("set key: %w", context.Canceled), true},
		{"canceled ctx, joined canceled error", canceled, errors.Join(rueidis.ErrDoCacheAborted, context.Canceled), true},
		{"canceled ctx, deadline error", canceled, context.DeadlineExceeded, false},
		{"canceled ctx, dial timeout", canceled, dialTimeoutErr(t), false},
		{"canceled ctx, server error", canceled, serverErr, false},
		{"expired ctx, deadline error", expired, context.DeadlineExceeded, false},
		{"expired ctx, wrapped deadline error", expired, fmt.Errorf("read key: %w", context.DeadlineExceeded), false},
		{"expired ctx, dial timeout", expired, dialTimeoutErr(t), false},
		{"expired ctx, canceled error", expired, context.Canceled, false},
		{"expired ctx, server error", expired, serverErr, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, redcache.CallerCanceled(tc.ctx, tc.err))
		})
	}
}
