package mongodb

import (
	"context"
	"fmt"

	"github.com/nazarvolpis/outbox_demo/internal/application"
	"github.com/nazarvolpis/outbox_demo/internal/domain"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type repo struct {
	ordersCollection *mongo.Collection
	outboxCollection *mongo.Collection
	client           *mongo.Client
}

func NewOrdersRepo(client *mongo.Client) *repo {
	db := client.Database("outbox-demo")

	return &repo{
		ordersCollection: db.Collection("orders"),
		outboxCollection: db.Collection("outbox"),
		client:           client,
	}
}

type Order struct {
	ID      bson.ObjectID `bson:"_id"`
	Article string        `bson:"article"`
}

func (r *repo) Save(ctx context.Context, order *domain.Order) error {
	document := Order{
		ID:      bson.NewObjectID(),
		Article: order.Article(),
	}

	_, err := r.ordersCollection.InsertOne(ctx, document)
	if err != nil {
		return fmt.Errorf("failed to insert order: %w", err)
	}

	return nil
}

func (r *repo) EmitNewOrderEvent(ctx context.Context, article string) error {
	document := Event{
		ID:           bson.NewObjectID(),
		Subject:      "order.created",
		Message:      article,
		Status:       EventStatusCreated,
		RetriesCount: 0,
	}

	_, err := r.outboxCollection.InsertOne(ctx, document)
	if err != nil {
		return fmt.Errorf("failed to insert event: %w", err)
	}

	return nil
}

func (r *repo) WithinTransaction(ctx context.Context, tx func(ctx context.Context, s application.OrderStorage) error) error {
	session, err := r.client.StartSession()
	if err != nil {
		return fmt.Errorf("failed to init a transaction: %w", err)
	}
	defer session.EndSession(ctx)

	_, err = session.WithTransaction(ctx, func(ctx context.Context) (interface{}, error) {
		if txErr := tx(ctx, r); txErr != nil {
			return nil, txErr
		}

		return nil, nil
	})

	if err != nil {
		return fmt.Errorf("transaction aborted: %w", err)
	}

	return nil
}
