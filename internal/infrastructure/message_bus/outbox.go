package messagebus

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/nazarvolpis/outbox_demo/internal/infrastructure/mongodb"
	"github.com/nazarvolpis/outbox_demo/internal/shared"
)

type outboxPublisher struct {
}

func (obp *outboxPublisher) Do(ctx context.Context, event *mongodb.Event) error {
	//simulates work
	time.Sleep(time.Second)

	//simulates success or failure
	switch rand.UintN(3) {
	case 0:
		fmt.Printf("Event published: '%s->%s'\n", event.Message, event.Subject)
		return nil
	case 1:
		return shared.ErrOutboxUnprocessableEvent
	default:
		return errors.New("unexpected")
	}
}

func NewOutboxPublisher() *outboxPublisher {
	return &outboxPublisher{}
}
