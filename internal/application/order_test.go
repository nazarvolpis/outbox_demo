package application_test

import (
	"context"
	"errors"
	"testing"

	"github.com/nazarvolpis/outbox_demo/internal/application"
	"github.com/nazarvolpis/outbox_demo/internal/application/mocks"
	"github.com/nazarvolpis/outbox_demo/internal/domain"
	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
)

type orderStorageMock struct {
	*mocks.MockOrderStorage
}

func (m orderStorageMock) expectTx(err error) {
	m.
		EXPECT().
		WithinTransaction(gomock.Any(), gomock.Any()).
		Do(func(ctx context.Context, tx func(ctx context.Context, s application.OrderStorage) error) error {
			err := tx(ctx, m)
			if err != nil {
				return err
			}

			return err
		}).Return(err)
}

func (m orderStorageMock) expectSave(err error) {
	m.
		EXPECT().
		Save(gomock.Any(), gomock.Any()).
		Return(err)
}

func (m orderStorageMock) expectEmitEvent(err error) {
	m.
		EXPECT().
		EmitNewOrderEvent(gomock.Any(), gomock.Any()).
		Return(err)
}

func newOrderStorageMock(t *testing.T) *orderStorageMock {
	t.Helper()

	ctrl := gomock.NewController(t)
	t.Cleanup(ctrl.Finish)

	return &orderStorageMock{MockOrderStorage: mocks.NewMockOrderStorage(ctrl)}
}

func TestOrderService_Create(t *testing.T) {
	t.Parallel()

	t.Run("returns error when article is not valid", func(t *testing.T) {
		t.Parallel()

		service := application.NewOrderService(newOrderStorageMock(t))
		err := service.Craete(context.Background(), domain.InvalidArticle())

		assert.ErrorIs(t, err, application.ErrInvalidArticle)
	})

	t.Run("returns error when fails to save order", func(t *testing.T) {
		t.Parallel()

		storageMock := newOrderStorageMock(t)
		expectedErr := errors.New("failed to save order")
		storageMock.expectTx(expectedErr)
		storageMock.expectSave(expectedErr)

		service := application.NewOrderService(storageMock)
		err := service.Craete(context.Background(), domain.ValidArticle())

		assert.ErrorIs(t, err, expectedErr)
	})

	t.Run("returns error when fails to emit event", func(t *testing.T) {
		t.Parallel()

		storageMock := newOrderStorageMock(t)
		expectedErr := errors.New("failed to emit event")
		storageMock.expectTx(expectedErr)
		storageMock.expectSave(nil)
		storageMock.expectEmitEvent(expectedErr)

		service := application.NewOrderService(storageMock)
		err := service.Craete(context.Background(), domain.ValidArticle())

		assert.ErrorIs(t, err, expectedErr)
	})

	t.Run("returns error when transaction fails", func(t *testing.T) {
		t.Parallel()

		storageMock := newOrderStorageMock(t)
		expectedErr := errors.New("failed to commit changes")
		storageMock.expectTx(expectedErr)
		storageMock.expectSave(nil)
		storageMock.expectEmitEvent(nil)

		service := application.NewOrderService(storageMock)
		err := service.Craete(context.Background(), domain.ValidArticle())

		assert.ErrorIs(t, err, expectedErr)
	})

	t.Run("returns nil when succeeds", func(t *testing.T) {
		t.Parallel()

		storageMock := newOrderStorageMock(t)
		storageMock.expectTx(nil)
		storageMock.expectSave(nil)
		storageMock.expectEmitEvent(nil)

		service := application.NewOrderService(storageMock)
		err := service.Craete(context.Background(), domain.ValidArticle())

		assert.NoError(t, err)
	})
}
