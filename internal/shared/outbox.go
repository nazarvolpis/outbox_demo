package shared

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"
)

var (
	ErrOutboxNoEvents           = errors.New("no_events_found")
	ErrOutboxUnprocessableEvent = errors.New("unporcessable_event")
)

//go:generate mockgen -source=outbox.go -destination=mocks/mock_outbox.go -package=mocks
type Event interface {
	Retries() int
}

//go:generate mockgen -source=outbox.go -destination=mocks/mock_outbox.go -package=mocks
type Publisher[E Event] interface {
	Do(ctx context.Context, event E) error
}

//go:generate mockgen -source=outbox.go -destination=mocks/mock_outbox.go -package=mocks
type Storage[E Event] interface {
	//Fetches events
	Fetch(ctx context.Context) ([]E, error)

	//Changes events statuses to "UNEXPECTED_BEHAVIOR" for manual processing.
	MarkUnknownBehaviorEvents(ctx context.Context, events []E) error

	//Deletes successfully processed events from the outbox storage provider.
	DeleteSuccessEvents(ctx context.Context, events []E) error

	//Increments retries counts of the events, that failed to be processed.
	IncrementEventsRetries(ctx context.Context, events []E) error
}

type OutboxWorker[E Event] struct {
	pollingInterval time.Duration

	//Events bus provider
	publisher Publisher[E]

	//Outbox storage provider
	storage Storage[E]

	log             *zap.Logger
	shutdownTimeout time.Duration

	maxEventRetries int

	//Number of workers for asyncronious fetched batch processing.
	eventProcessingWorkersNumber int
}

type OutboxWorkerOpts struct {
	PolingInterval               time.Duration
	Log                          *zap.Logger
	ShutdownTimeout              time.Duration
	MaxEventRetries              int
	EventProcessingWorkersNumber int
}

func NewOutboxWorker[E Event](
	storage Storage[E],
	publisher Publisher[E],
	opts OutboxWorkerOpts,
) (*OutboxWorker[E], error) {
	var errs error

	if storage == nil {
		errs = errors.Join(
			errs,
			errors.New("'storage' cannot be nil"),
		)
	}

	if publisher == nil {
		errs = errors.Join(
			errs,
			errors.New("'publisher' cannot be nil"),
		)
	}

	if opts.Log == nil {
		errs = errors.Join(
			errs,
			errors.New("'Log' cannot be nil"),
		)
	}

	if opts.PolingInterval <= 0 {
		errs = errors.Join(
			errs,
			errors.New("invalid 'Interval' value, has to be greater than 0"),
		)
	}

	if opts.ShutdownTimeout <= 0 {
		errs = errors.Join(
			errs,
			errors.New("invalid 'ShutdownTimeout' value, has to be greater than 0"),
		)
	}

	if opts.MaxEventRetries < 1 {
		errs = errors.Join(
			errs,
			errors.New("invalid 'MaxRetries' value, has to be greater than 0"),
		)
	}

	if opts.EventProcessingWorkersNumber < 1 {
		errs = errors.Join(
			errs,
			errors.New("invalid 'WorkersCount' value, has to be greater than 0"),
		)
	}

	if errs != nil {
		return nil, errs
	}

	return &OutboxWorker[E]{
		pollingInterval:              opts.PolingInterval,
		publisher:                    publisher,
		storage:                      storage,
		log:                          opts.Log,
		maxEventRetries:              opts.MaxEventRetries,
		eventProcessingWorkersNumber: opts.EventProcessingWorkersNumber,
		shutdownTimeout:              opts.ShutdownTimeout,
	}, nil
}

func (ob *OutboxWorker[E]) Start(shutdownCtx context.Context) {
	//A timer to track polling intervals.
	timer := time.NewTimer(ob.pollingInterval)
	defer timer.Stop()

	ob.log.Info("Outbox worker has started processing")

	//An internal context used to finish processing even if shutdownCtx has been already canceled
	//or to forse stop when shutdown has timed out.
	ctx, cancelProcessing := context.WithCancel(context.Background())
	defer cancelProcessing()

outer:
	for shutdownCtx.Err() == nil {
		select {
		case <-shutdownCtx.Done():
			break outer
		case <-timer.C:
			//Starts processing cycle when interval has timed out.
			ob.processEvents(shutdownCtx, ctx, cancelProcessing, timer)
		}
	}

	ob.log.Info("Outbox worker has been shut down successfully")
}

func (ob *OutboxWorker[E]) processEvents(shutdownCtx, ctx context.Context, cancelProcessing func(), timer *time.Timer) {
	//1. Fetches the events.
	events, err := ob.storage.Fetch(shutdownCtx)

	//1.1 Resets the intreval timer if no events has been fetched or an error has veen encountered.
	if err != nil {
		if !errors.Is(err, ErrOutboxNoEvents) && !errors.Is(err, context.Canceled) {
			ob.log.Error("events fetching failed", zap.Error(err))
		}

		timer.Reset(ob.pollingInterval)
		return
	}

	//2. Runs async processing workers using Fan-Out/Fan-in pattern.
	done := ob.runEventsProcessingWorkers(ctx, events)

	//3. Listens either for shutdown signal or for processing completing signal.
	select {
	//3.1 When shutdown signal is recieved, starts listening for processing completing signal or shutdown timeout signal.
	case <-shutdownCtx.Done():
		ob.log.Info("Shutdown initialized")
		select {
		case <-done:
		//3.1.1 When shutdown times out, forses stop by canceling internal context mentioned above otherwise finishes processing
		case <-time.After(ob.shutdownTimeout):
			ob.log.Info("Failed to shut down in time, forsing stop...")
			cancelProcessing()
			<-done
			ob.log.Error("failed to shut down in time, forsed stop")
		}
	case <-done:
	}

	//3.2 resets the interval timer to 0 to for high load processing, after processing a batch of events.
	//When no events are fetched the interval is reset to be a configured value (in OutboxWorker.processEvents).
	timer.Reset(0)
}

func (ob *OutboxWorker[E]) runEventsProcessingWorkers(ctx context.Context, events []E) <-chan struct{} {
	//1. Initialises done, fan-in and fan-out chanels.
	done := make(chan struct{})
	jobs := make(chan E, len(events))
	results := make(chan struct {
		event E
		err   error
	})

	//2. Runs a fan-in func for results processing and overall process completing monitoring.
	go func() {
		defer close(done)
		for _, event := range events {
			jobs <- event
		}
		close(jobs)
		ob.processEventsResults(ctx, results)
	}()

	var wg sync.WaitGroup

	//3. Determines event processing workers nubmer.
	workerCount := ob.eventProcessingWorkersNumber
	if len(events) < workerCount {
		workerCount = len(events)
	}

	//4. Spins up the workers.
	for range workerCount {
		wg.Go(func() {
			for event := range jobs {
				results <- struct {
					event E
					err   error
				}{event, ob.publisher.Do(ctx, event)}
			}
		})
	}

	//5. Watches for workers to finish processing.
	go func() {
		defer close(results)
		wg.Wait()
	}()

	return done
}

func (ob *OutboxWorker[E]) processEventsResults(ctx context.Context, results chan struct {
	event E
	err   error
}) {
	//1. Initialises three groups of results:
	//'unknownBehaviorEvents' - unexpected behavior for manual processing that failed to be processed a configured number of times,
	//'retriesIncrementEvents' - events that failed to be processed and need to increment their retiries count,
	//'successEvents' - either successfully processed events or discarted by publisher.
	var unknownBehaviorEvents, retriesIncrementEvents, successEvents []E

	//2. Colects the results of the event processing workers and determines the right event group.
	for result := range results {
		if result.err == nil || errors.Is(result.err, ErrOutboxUnprocessableEvent) {
			successEvents = append(successEvents, result.event)
		} else if result.event.Retries() == ob.maxEventRetries {
			unknownBehaviorEvents = append(unknownBehaviorEvents, result.event)
		} else {
			retriesIncrementEvents = append(retriesIncrementEvents, result.event)
		}
	}

	//3. Spins up async groups updates and finishes processing
	var wg sync.WaitGroup
	wg.Add(3)

	go ob.batchUpdate(
		ctx,
		&wg,
		ob.storage.MarkUnknownBehaviorEvents,
		"failed to update 'unexpected_behavior' events",
		"events behavior is unknown",
		ob.log.Error,
		unknownBehaviorEvents,
	)

	go ob.batchUpdate(
		ctx,
		&wg,
		ob.storage.DeleteSuccessEvents,
		"failed to delete successfull events",
		"events have been processed successfully",
		ob.log.Info,
		successEvents,
	)

	go ob.batchUpdate(
		ctx,
		&wg,
		ob.storage.IncrementEventsRetries,
		"failed to increment events retries",
		"events retries have been incremented successfully",
		ob.log.Debug,
		retriesIncrementEvents,
	)

	wg.Wait()
}

func (ob *OutboxWorker[E]) batchUpdate(
	ctx context.Context,
	wg *sync.WaitGroup,
	action func(context.Context, []E) error,
	errMsg, msg string,
	logFunc func(msg string, fields ...zap.Field),
	batch []E) {

	defer wg.Done()

	if len(batch) > 0 {
		err := action(ctx, batch)
		if err != nil {
			ob.log.Error(errMsg, zap.Error(err))
		} else {
			logFunc(msg, zap.Int("total", len(batch)))
		}

	}
}
