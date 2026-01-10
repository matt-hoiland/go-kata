package user_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	user "concurrent-aggregator"
)

func TestAggregator_Aggregate(t *testing.T) {
	t.Parallel()

	t.Run("error", func(t *testing.T) {
		t.Parallel()

		t.Run("ProfileService", func(t *testing.T) {
			t.Parallel()

			errProfileService := errors.New("profile service error")

			a := user.NewAggregator(
				&fakeProfileService{
					getName: func(ctx context.Context, id int) (string, error) {
						return "", errProfileService
					},
				},
				&fakeOrdersService{
					getOrders: func(ctx context.Context, id int) (int, error) {
						return 5, nil
					},
				},
			)

			u, err := a.Aggregate(12345)

			require.ErrorIs(t, err, errProfileService)
			assert.Nil(t, u)
		})

		t.Run("OrderService", func(t *testing.T) {
			t.Parallel()

			errOrderService := errors.New("order service error")

			a := user.NewAggregator(
				&fakeProfileService{
					getName: func(ctx context.Context, id int) (string, error) {
						return "Alice", nil
					},
				},
				&fakeOrdersService{
					getOrders: func(ctx context.Context, id int) (int, error) {
						return 0, errOrderService
					},
				},
			)

			u, err := a.Aggregate(12345)

			require.ErrorIs(t, err, errOrderService)
			assert.Nil(t, u)
		})
	})

	t.Run("synctest", func(t *testing.T) {
		t.Parallel()

		t.Run("success", func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				a := user.NewAggregator(
					&fakeProfileService{
						getName: func(ctx context.Context, id int) (string, error) {
							time.Sleep(10 * time.Second)
							return "Alice", nil
						},
					},
					&fakeOrdersService{
						getOrders: func(ctx context.Context, id int) (int, error) {
							time.Sleep(5 * time.Second)
							return 5, nil
						},
					},
				)

				start := time.Now()
				u, err := a.Aggregate(12345)
				synctest.Wait()
				duration := time.Since(start)

				require.NoError(t, err)
				assert.Equal(t, u, &user.User{"Alice", 5})
				assertDurationWithinDelta(t, duration, 10*time.Second, 10*time.Microsecond)
			})
		})

		t.Run("error/context_deadline_exceeded", func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				a := user.NewAggregator(
					&fakeProfileService{
						getName: func(ctx context.Context, id int) (string, error) {
							select {
							case <-ctx.Done():
								return "", ctx.Err()
							case <-time.After(30 * time.Second):
								return "Alice", nil
							}
						},
					},
					&fakeOrdersService{
						getOrders: func(ctx context.Context, id int) (int, error) {
							select {
							case <-ctx.Done():
								return 0, ctx.Err()
							case <-time.After(5 * time.Second):
								return 5, nil
							}
						},
					},
					user.WithTimeout(10*time.Second),
				)

				start := time.Now()
				u, err := a.Aggregate(12345)

				synctest.Wait()
				duration := time.Since(start)

				require.ErrorIs(t, err, context.DeadlineExceeded)
				assert.Nil(t, u)
				assertDurationWithinDelta(t, duration, 10*time.Second, 10*time.Microsecond)
			})
		})
	})
}

func assertDurationWithinDelta(t *testing.T, actual time.Duration, expected time.Duration, delta time.Duration) bool {
	t.Helper()

	diff := expected - actual

	if diff < 0 {
		diff = -diff
	}

	if diff > delta {
		t.Errorf(`actual duration deviates from expected more than tolerated delta
		expected:   %s
		actual:     %s
		difference: %s
		delta:      %s`, expected, actual, diff, delta)
		return false
	}
	return true
}

type fakeOrdersService struct {
	getOrders func(ctx context.Context, id int) (int, error)
}

var _ user.OrderService = (*fakeOrdersService)(nil)

func (fos *fakeOrdersService) GetOrders(ctx context.Context, id int) (int, error) {
	if fos.getOrders == nil {
		panic("unimplemented")
	}
	return fos.getOrders(ctx, id)
}

type fakeProfileService struct {
	getName func(ctx context.Context, id int) (string, error)
}

var _ user.ProfileService = (*fakeProfileService)(nil)

func (fps *fakeProfileService) GetName(ctx context.Context, id int) (string, error) {
	if fps.getName == nil {
		panic("unimplemented")
	}
	return fps.getName(ctx, id)
}
