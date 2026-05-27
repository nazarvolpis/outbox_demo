package main

import (
	"context"
	"fmt"
	"os"
	"time"

	messagebus "github.com/nazarvolpis/outbox_demo/internal/infrastructure/message_bus"
	"github.com/nazarvolpis/outbox_demo/internal/infrastructure/mongodb"

	"github.com/nazarvolpis/outbox_demo/internal/shared"
	"go.uber.org/zap"
)

type app struct {
	outbox *shared.OutboxWorker[*mongodb.Event]
	log    *zap.Logger
}

func (app *app) run(ctx context.Context) {
	app.log.Info("starting outbox worker...")
	app.outbox.Start(ctx)
}

func wireApp(ctx context.Context) (*app, error) {
	log, err := shared.NewDebugLogger()
	if err != nil {
		return nil, fmt.Errorf("faikled to create app logger: %w", err)
	}

	client, err := mongodb.Connect(ctx, os.Getenv("MONGODB_URI"))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to mongodb: %w", err)
	}

	outboxWorker, err := shared.NewOutboxWorker(
		mongodb.NewOutbox(client.Database("outbox-demo")),
		messagebus.NewOutboxPublisher(),
		shared.OutboxWorkerOpts{
			PolingInterval:               time.Second * 3,
			Log:                          log.With(zap.String("component", "OUTBOX_WORKER")),
			ShutdownTimeout:              time.Second * 3,
			MaxEventRetries:              5,
			EventProcessingWorkersNumber: 5,
		},
	)

	if err != nil {
		return nil, fmt.Errorf("failed to create OutboxWorker: %w", err)
	}

	return &app{outboxWorker, log}, nil
}
