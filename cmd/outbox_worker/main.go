package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	ctx, _ := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	app, err := wireApp(ctx)
	if err != nil {
		log.Fatalf("failed to wire app: %s", err)
	}

	app.run(ctx)
}
