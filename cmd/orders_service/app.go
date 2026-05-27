package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/nazarvolpis/outbox_demo/internal/application"
	"github.com/nazarvolpis/outbox_demo/internal/infrastructure/mongodb"
	"github.com/nazarvolpis/outbox_demo/internal/port"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type app struct {
	server *http.Server
	client *mongo.Client
}

func (a *app) run(ctx context.Context) {
	go func() {
		log.Printf("starting http server on %s...", a.server.Addr)
		if err := a.server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("failed to spin up http server: %s", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting the server down...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := a.server.Shutdown(shutdownCtx); err != nil {
		log.Printf("http server forced to shutdown: %s", err)
	}

	log.Println("server has been shut down")
}

func wireApp(ctx context.Context) (*app, error) {
	client, err := mongodb.Connect(ctx, os.Getenv("MONGODB_URI"))
	if err != nil {
		return nil, fmt.Errorf("failed to connect to mongodb: %w", err)
	}

	router := gin.Default()
	router.GET("/health", func(ctx *gin.Context) { ctx.Status(http.StatusOK) })
	port.RegisterOrderRoutes(router, application.NewOrderService(mongodb.NewOrdersRepo(client)))

	return &app{
		server: &http.Server{
			Addr:    ":8080",
			Handler: router,
		},
		client: client,
	}, nil
}
