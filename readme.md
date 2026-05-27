# Transactional Outbox Pattern Demo

This repository is intentionally designed so you can **observe the Transactional Outbox Pattern working in real time**, even if you do not write Go professionally.

Everything runs through isolated Docker containers and terminal logs so you can clearly watch:

- Orders being created
- Events being stored atomically
- Background workers polling events
- Random failures occurring
- Automatic retries happening
- Poison events being quarantined

---

# What Is the Transactional Outbox Pattern?

The **Transactional Outbox Pattern** solves one of the most important reliability problems in distributed systems:

> How can a service safely update its database *and* publish an event without losing consistency?

Imagine a user creates an order.

Your service must:

1. Save the order to the database
2. Publish an `order.created` event

The problem is that:

- the database
- and the message broker

are **two completely separate systems**.

If one succeeds and the other fails, the system becomes inconsistent.

---

# The Reliability Problem

## Dangerous Scenario #1 — Database Succeeds, Event Fails

The order is saved successfully:

```text
Order saved successfully
```

But the event publish fails:

```text
Network timeout while publishing event
```

Now:

- the order exists in the database
- but other services never learn about it

This creates silent data inconsistency.

---

## Dangerous Scenario #2 — Event Succeeds, Database Fails

The event publishes first:

```text
order.created published
```

But afterward the database transaction fails.

Now:

- other services believe the order exists
- but the order was never committed

This is even worse.

---

# How the Outbox Pattern Solves This

Instead of publishing directly during the request, the service stores the event inside the database transaction itself.

## Step 1 — Save Everything Inside One Transaction

The application writes:

- the order
- the outbox event

inside the **same MongoDB transaction**.

```text
BEGIN TRANSACTION

INSERT ORDER
INSERT OUTBOX EVENT

COMMIT
```

This guarantees:

- both operations succeed together
- or both fail together

No inconsistent state is possible.

---

## Step 2 — Background Worker Polls the Outbox

A separate worker continuously polls the `outbox` collection.

When events are found:

1. The worker attempts to publish them
2. Failed events are retried
3. Successful events are removed

---

## Step 3 — Guaranteed Delivery

If the network crashes temporarily:

- the event remains safely stored in MongoDB
- retries continue automatically later

This provides:

- **at-least-once delivery**
- **fault tolerance**
- **eventual consistency**

without distributed transactions.

---

# What This Demo Shows

This demo intentionally simulates a production-like architecture.

There are **three independent systems** running separately:

| Component         | Responsibility                                      |
| ----------------- | --------------------------------------------------- |
| MongoDB           | Stores orders and outbox events                     |
| `orders_service`  | Accepts HTTP requests and creates transactions      |
| `outbox_worker`   | Polls and publishes outbox events asynchronously    |

---

# Architecture Overview

```text
Client Request
      │
      ▼
orders_service
      │
      ├── Insert Order
      ├── Insert Outbox Event
      │
      ▼
MongoDB Transaction Commit
      │
      ▼
outbox_worker Polls Events
      │
      ├── Publish Success ─────► Delete Event
      │
      ├── Temporary Failure ───► Increment Retries
      │
      └── Max Retries Hit ────► mark UNKNOWN_BEHAVIOR
```

---

# Running the Demo

> IMPORTANT:
>
> Run each component in a separate terminal so the logs remain isolated and easy to follow.
> Run all the commands in outbox_demo root paht.

---

# Terminal 1 — Start MongoDB Replica Set &  Create Docker Network

MongoDB transactions require a replica set, even locally.

## Start MongoDB

```bash
docker run --name outbox_db -d -p 27017:27017 mongo:8.3 --replSet rs0 --bind_ip_all \
  && sleep 2 \
  && docker exec -it outbox_db mongosh --eval "rs.initiate()" \
  && docker network create outbox_net \
  && docker network connect outbox_net outbox_db
```

Expected logs (the values might differ, but this structure indicates that everything went smoothly):

```text
initiate()"
6684c933b6649264a1d4385f0e3173d736684571656cfde07c6d271414911fa8
{
  info2: 'no configuration specified. Using a default configuration for the set',
  me: '6684c933b664:27017',
  ok: 1,
  '$clusterTime': {
    clusterTime: Timestamp({ t: 1779877940, i: 1 }),
    signature: {
      hash: Binary.createFromBase64('AAAAAAAAAAAAAAAAAAAAAAAAAAA=', 0),
      keyId: Long('0')
    }
  },
  operationTime: Timestamp({ t: 1779877940, i: 1 })
}
```

You only need to do this once.

---

# Terminal 1 — Build the API Container

## Build the API Image

```bash
docker build -t outbox-api -f ./Dockerfile.orders_service .
```

---

## Run the API Container

```bash
docker run --rm \
  --name orders_service \
  --network outbox_net \
  -p 8080:8080 \
  -e MONGODB_URI="mongodb://outbox_db:27017/outbox-demo?replicaSet=rs0&directConnection=true" \
  outbox-api
```

Expected logs:

```text
starting http server on :8080...
```

---

# Terminal 2 — Build the Worker Container

## Build the Worker Image

```bash
docker build -t outbox-worker -f  ./Dockerfile.outbox_worker .
```

---

## Run the Worker

```bash
docker run --rm \
  --name outbox_worker \
  --network outbox_net \
  -e MONGODB_URI="mongodb://outbox_db:27017/outbox-demo?replicaSet=rs0&directConnection=true" \
  outbox-worker
```

Expected logs:

```text
starting outbox worker...
Outbox worker has started processing
```

---

# API Usage

Now that all systems are running independently, you can trigger requests manually and observe the entire event pipeline.

---

# Health Check

```bash
curl http://localhost:8080/health
```

Expected response:

```text
200 OK
```

---

# Create a Single Order

```bash
curl -X POST http://localhost:8080/order \
  -H "Content-Type: application/json" \
  -d '{"article":"Mechanical Keyboard Blue Switches"}'
```

Expected response:

```text
HTTP 201 Created
```

---

# What Happens After This Request?

## Inside `orders_service`

The API service:

1. Validates the payload
2. Opens a MongoDB transaction
3. Inserts the order
4. Inserts an outbox event
5. Commits the transaction

---

## Inside `outbox_worker`

The worker then:

1. Polls MongoDB
2. Fetches outbox events
3. Attempts publishing
4. Retries temporary failures
5. Removes successful events

Watch the worker logs carefully to observe the process live.

---

# Stress Testing the Worker

To better visualize concurrent processing and retries:

```bash
curl -X POST http://localhost:8080/test-orders
```

This endpoint instantly creates **20 orders**.

The worker will then:

- fetch event batches
- process events concurrently
- retry temporary failures
- remove successful events

You will clearly see the Fan-Out / Fan-In worker architecture operating in real time.

---

# Simulated Failure Scenarios

Real distributed systems fail constantly:

- network timeouts
- broker outages
- malformed messages
- unstable infrastructure

This demo intentionally injects random failures into the publisher.

---

# Publisher logic to simulate unpredictable failures

```go
switch rand.UintN(3) {
case 0:
    fmt.Printf("Event published: '%s->%s'\n", event.Message, event.Subject)
    return nil

case 1:
    return shared.ErrOutboxUnprocessableEvent

default:
    return errors.New("unexpected")
}
```

---

# Possible Outcomes

## 1. Successful Publish

```go
return nil
```

### Behavior

- event processed successfully
- event removed from outbox

---

## 2. Unprocessable Event

```go
return shared.ErrOutboxUnprocessableEvent
```

### Behavior

- event considered permanently invalid
- event deleted immediately
- no retries performed

### Simulates

- malformed payloads
- invalid schemas
- business rule violations

---

## 3. Temporary Failure

```go
return errors.New("unexpected")
```

### Behavior

- retry counter increments
- event remains in outbox
- worker retries automatically later

### Simulates

- network failures
- broker downtime
- temporary outages

---

# Dead Letter / Poison Events

If an event repeatedly fails:

```text
MaxEventRetries = 5
```

the worker changes its status to:

```text
UNKNOWN_BEHAVIOR
```

and removes it from the polling loop.

This behaves similarly to a **Dead Letter Queue (DLQ)**.

These events can later be inspected manually by engineers.

---

# Concurrent Processing Model

The worker uses a:

# Fan-Out / Fan-In Architecture

---

# Fan-Out

Fetched events are distributed across multiple goroutines:

```go
EventProcessingWorkersNumber: 5
```

Multiple events process simultaneously.

---

# Fan-In

Results merge back together into grouped batches:

- successful events
- retry events
- unknown behavior events

MongoDB updates are then executed using efficient bulk operations.

---

# Summary

This repository demonstrates a realistic implementation of the **Transactional Outbox Pattern** using:

- MongoDB transactions
- asynchronous workers
- concurrent processing
- retry handling
- poison event quarantine
- fault-tolerant event delivery

The demo is intentionally structured so you can visually observe the outbox pattern operating live through isolated logs and simulated failures.