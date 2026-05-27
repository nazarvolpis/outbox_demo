package application

import (
	"context"
	"errors"
	"fmt"

	"github.com/nazarvolpis/outbox_demo/internal/domain"
)

var (
	ErrInvalidArticle = errors.New("invalid_article")
)

//go:generate mockgen -source=order.go -destination=mocks/mock_order.go -package=mocks
type OrderStorage interface {
	Save(ctx context.Context, order *domain.Order) error
	EmitNewOrderEvent(ctx context.Context, article string) error
	WithinTransaction(ctx context.Context, tx func(ctx context.Context, s OrderStorage) error) error
}

type OrderService struct {
	storage OrderStorage
}

func NewOrderService(storage OrderStorage) *OrderService {
	return &OrderService{storage}
}

// Simulates creating outbox scenario by creating an order and saving a coresponding event to outbox storage provider
func (s *OrderService) Craete(ctx context.Context, article string) error {
	order, err := domain.NewOrder(article)
	if err != nil {
		return fmt.Errorf("failed to create order: %w", ErrInvalidArticle)
	}

	//Opens a transaction to ensure atomicity
	err = s.storage.WithinTransaction(ctx, func(ctx context.Context, s OrderStorage) error {
		//Saves an order
		err := s.Save(ctx, order)
		if err != nil {
			return fmt.Errorf("failed to save order: %w", err)
		}

		//Saves an event
		err = s.EmitNewOrderEvent(ctx, order.Article())
		if err != nil {
			return fmt.Errorf("failed to emit new order event: %w", err)
		}

		return nil
	})

	if err != nil {
		return fmt.Errorf("failed to create order: %w", err)
	}

	return nil
}
