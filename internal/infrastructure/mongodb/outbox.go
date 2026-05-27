package mongodb

import (
	"context"
	"fmt"

	"github.com/nazarvolpis/outbox_demo/internal/shared"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type Event struct {
	ID           bson.ObjectID `bson:"_id"`
	Subject      string        `bson:"subject"`
	Message      string        `bson:"message"`
	RetriesCount int           `bson:"retries"`
	Status       eventStatus   `bson:"status"`
}

func (e Event) Retries() int {
	return e.RetriesCount
}

type eventStatus string

var (
	EventStatusCreated         eventStatus = "CREATED"
	eventStatusUnknownBehavior eventStatus = "UNKNOWN_BEHAVIOR"
)

type Outbox struct {
	collection *mongo.Collection
}

func NewOutbox(db *mongo.Database) *Outbox {
	return &Outbox{
		collection: db.Collection("outbox"),
	}
}

func (ob *Outbox) Fetch(ctx context.Context) ([]*Event, error) {
	cursor, err := ob.collection.Find(
		ctx,
		bson.D{
			{Key: "status", Value: bson.D{
				{Key: "$ne", Value: eventStatusUnknownBehavior},
			}},
		},
		options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(10),
	)

	if err != nil {
		return nil, fmt.Errorf("failed to find events: %w", err)
	}

	defer cursor.Close(ctx)

	var events []*Event
	if err := cursor.All(ctx, &events); err != nil {
		return nil, fmt.Errorf("failed to unmarshal events: %w", err)
	}

	if len(events) == 0 {
		return nil, shared.ErrOutboxNoEvents
	}

	return events, nil
}

func (ob *Outbox) MarkUnknownBehaviorEvents(ctx context.Context, events []*Event) error {
	_, err := ob.collection.UpdateMany(
		ctx,
		getIDsFilterFromEvents(events),
		bson.M{
			"$set": bson.M{
				"status": eventStatusUnknownBehavior,
			},
		},
	)

	if err != nil {
		return fmt.Errorf("failed to update events statuses: %w", err)
	}

	return nil
}

func (ob *Outbox) DeleteSuccessEvents(ctx context.Context, events []*Event) error {
	_, err := ob.collection.DeleteMany(
		ctx,
		getIDsFilterFromEvents(events),
	)

	if err != nil {
		return fmt.Errorf("failed to delete sucess events: %w", err)
	}

	return nil
}

func (ob *Outbox) IncrementEventsRetries(ctx context.Context, events []*Event) error {
	_, err := ob.collection.UpdateMany(
		ctx,
		getIDsFilterFromEvents(events),
		bson.M{
			"$inc": bson.M{
				"retries": 1,
			},
		},
	)

	if err != nil {
		return fmt.Errorf("failed to increase event retries: %w", err)
	}

	return nil
}

func getIDsFilterFromEvents(events []*Event) bson.M {
	ids := make([]bson.ObjectID, len(events))

	for i, event := range events {
		ids[i] = event.ID
	}

	return bson.M{
		"_id": bson.M{
			"$in": ids,
		},
	}
}
