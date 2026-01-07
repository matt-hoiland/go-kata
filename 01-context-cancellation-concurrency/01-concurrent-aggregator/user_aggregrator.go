package user

import (
	"context"
	"time"

	"golang.org/x/sync/errgroup"
)

type ProfileService interface {
	GetName(ctx context.Context, id int) (string, error)
}

type Order struct {
	Orders int
}

type OrderService interface {
	GetOrders(ctx context.Context, id int) (int, error)
}

type User struct {
	Name   string
	Orders int
}

type Option func(*Aggregator)

func WithTimeout(duration time.Duration) Option {
	return func(a *Aggregator) {
		a.timeout = duration
	}
}

type Aggregator struct {
	profileService ProfileService
	orderService   OrderService
	timeout        time.Duration
}

func NewAggregator(profileService ProfileService, orderService OrderService, options ...Option) *Aggregator {
	a := &Aggregator{
		profileService: profileService,
		orderService:   orderService,
	}

	for _, option := range options {
		option(a)
	}

	return a
}

func (a *Aggregator) Aggregate(id int) (*User, error) {
	ctx, cancel := context.WithTimeout(context.Background(), a.timeout)
	defer cancel()

	eg, ctx := errgroup.WithContext(ctx)

	var (
		name   string
		orders int
	)

	eg.Go(func() error {
		var err error
		name, err = a.profileService.GetName(ctx, id)
		return err
	})

	eg.Go(func() error {
		var err error
		orders, err = a.orderService.GetOrders(ctx, id)
		return err
	})

	err := eg.Wait()
	if err != nil {
		return nil, err
	}

	return &User{
		Name:   name,
		Orders: orders,
	}, nil
}
