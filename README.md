
# Flash-Sale Inventory System

## High-Concurrency Ticket Booking System

A system design for handling flash-sale ticket purchases under extremely high traffic while guaranteeing inventory correctness and preventing overselling.

---


## Table of Contents

1. [Problem Statement](#1-problem-statement)
2. [Functional and Non-Functional Requirements](#2-functional-and-non-functional-requirements)
3. [Assumptions and Constraints](#3-assumptions-and-constraints)
4. [High-Level Architecture](#4-high-level-architecture)
5. [Inventory Management and Concurrency Control](#5-inventory-management-and-concurrency-control)
6. [Idempotency and Duplicate Request Prevention](#6-idempotency-and-duplicate-request-prevention)
7. [Database Design](#7-database-design)
8. [Reservation API and Purchase Flow](#8-reservation-api-and-purchase-flow)
9. [Reservation Expiry and Inventory Recovery](#9-reservation-expiry-and-inventory-recovery)
10. [Payment Processing and Booking Confirmation](#10-payment-processing-and-booking-confirmation)
11. [Transactional Outbox Pattern and Kafka Integration](#11-transactional-outbox-pattern-and-kafka-integration)
12. [Redis Caching, Rate Limiting, and Flash-Sale Traffic Protection](#12-redis-caching-rate-limiting-and-flash-sale-traffic-protection)
13. [Handling 50,000 Concurrent Requests and Database Scalability](#13-handling-50000-concurrent-requests-and-database-scalability)
14. [Failure Scenarios, Fault Tolerance, and Recovery](#14-failure-scenarios-fault-tolerance-and-recovery)
15. [Monitoring, Logging, Metrics, and Alerting](#15-monitoring-logging-metrics-and-alerting)
16. [Final System Architecture](#16-final-system-architecture)

---

## 1. Problem Statement

Design a flash-sale inventory system capable of selling **10,000 concert tickets within 3 seconds** while handling a large number of concurrent purchase requests.

The system must guarantee that:

- Tickets are never oversold.
- Multiple users competing for the same inventory cannot purchase the same ticket.
- The system handles high request volumes efficiently.
- Inventory updates remain consistent.
- The database does not require full-table locking for every purchase.
- Failed or abandoned payments do not permanently consume inventory.

### 1.1 Problem Scenario

Assume the following scenario:

| Parameter | Value |
|---|---:|
| Total available tickets | 10,000 |
| Concurrent users | 50,000 |
| Sale duration | 3 seconds |
| Tickets requested per user | 1 |
| Maximum tickets that can be allocated | 10,000 |

When the sale begins, 50,000 users may attempt to purchase tickets simultaneously.

The system must ensure that no more than 10,000 tickets are successfully allocated, even under heavy concurrent traffic.

### 1.2 Primary Challenges

1. **Concurrency:** Multiple users may attempt to purchase the same available inventory simultaneously.
2. **Overselling Prevention:** Inventory must never become negative or exceed the available ticket quantity.
3. **Performance:** The system must process a large burst of requests within a very short time.
4. **Database Contention:** The design should avoid unnecessary database locking and bottlenecks.
5. **Payment Reliability:** Failed, abandoned, or delayed payments must be handled without permanently consuming inventory.

### 1.3 Design Goal

Build a scalable and reliable architecture that supports high-concurrency ticket reservations, maintains strong inventory consistency, and provides a smooth purchase experience.


---

## 2. Functional and Non-Functional Requirements

### 2.1 Functional Requirements

The system should support the following operations:

| Requirement | Description |
|---|---|
| View Event | Users can view event details and ticket availability. |
| Join Flash Sale | Users can access the sale when it opens. |
| Reserve Ticket | Users can temporarily reserve an available ticket. |
| Prevent Duplicate Booking | A user cannot reserve more tickets than allowed. |
| Process Payment | Users can pay for their reserved tickets. |
| Confirm Booking | Successful payment converts a reservation into a confirmed booking. |
| Release Inventory | Expired or failed reservations return tickets to available inventory. |
| View Booking | Users can check their booking status. |

### 2.2 Reservation and Booking Lifecycle

A reservation temporarily holds a ticket for a user while they complete payment.

For example:

1. A user requests a ticket.
2. The system reserves one available ticket.
3. The user receives a limited time window (e.g., 5 minutes) to complete payment.
4. If payment succeeds, the reservation becomes a confirmed booking.
5. If payment fails or the reservation expires, the ticket is released back into available inventory.

This prevents abandoned reservations from permanently consuming inventory.

### 2.3 Non-Functional Requirements

| Requirement | Design Target |
|---|---|
| Inventory Consistency | Zero overselling |
| Sale Capacity | Allocate up to 10,000 tickets during the 3-second sale window |
| Concurrent Traffic | Handle 50,000 simultaneous purchase attempts as an initial design assumption |
| API Latency | Target p95 reservation response below 200 ms under expected load |
| Availability | Continue serving requests during individual application-instance failures |
| Scalability | Support horizontal scaling of API servers |
| Fault Tolerance | Handle payment failures, retries and temporary service interruptions |
| Security | Prevent unauthorized purchases and duplicate payment processing |

These performance values are proposed engineering targets and will be validated through load testing.

### 2.4 Critical System Guarantees

The system must provide the following guarantees:

1. **No Overselling:** Available inventory must never become negative, and no more tickets than the event capacity can be reserved.
2. **No Duplicate Reservations:** Retrying the same purchase request must not create multiple reservations.
3. **Reliable Payment Processing:** Duplicate payment callbacks or retries must not create duplicate bookings or payment records.
4. **Inventory Recovery:** Expired or failed reservations must eventually release their inventory.


---

## 3. Assumptions and Constraints

### 3.1 Assumptions

1. Each user can purchase a maximum of one ticket per request.
2. The initial event inventory contains 10,000 tickets.
3. Approximately 50,000 users may attempt to purchase tickets concurrently.
4. The flash sale remains open for a 3-second initial allocation window.
5. A successful reservation holds inventory for 5 minutes.
6. Payment processing happens asynchronously and may take longer than the initial flash-sale window.
7. A reservation becomes a confirmed booking only after successful payment verification.
8. Expired or failed reservations must release their inventory.
9. Users must be authenticated before making purchase requests.

### 3.2 Constraints

- Inventory must never be oversold.
- The system must avoid unnecessary full-table database locks.
- Duplicate requests must not create duplicate reservations.
- Payment callbacks may be delivered more than once.
- Application servers may fail while processing requests.
- The system must recover inventory from expired reservations.
- The design must support horizontal scaling as traffic increases.

### 3.3 Reservation Expiry Policy

A ticket reservation is valid for a limited period of 5 minutes.

If payment is successfully verified while the reservation is valid, the reservation is converted into a confirmed booking.

If the reservation expires without successful payment, the inventory is released back to the available pool.

Late payment responses must be handled carefully to prevent confirming expired reservations or creating duplicate bookings.


---

## 4. High-Level Architecture

### 4.1 Technology Stack

| Component | Technology | Responsibility |
|---|---|---|
| Load Balancer | Nginx / Cloud Load Balancer | Distribute incoming traffic across API instances |
| Backend | Node.js + Express | Handle APIs, authentication and business logic |
| Cache and Coordination | Redis | Caching, rate limiting and temporary coordination |
| Primary Database | MySQL | Store inventory, reservations, bookings and payments |
| Message Broker | Kafka | Process asynchronous events |
| Payment Gateway | Razorpay | Process ticket payments |
| Background Workers | Node.js | Process expired reservations and asynchronous events |

### 4.2 Architecture Diagram

```mermaid
flowchart TD
    U[Users] --> LB[Load Balancer]
    LB --> API1[Node.js API Instance 1]
    LB --> API2[Node.js API Instance 2]
    LB --> APIN[Node.js API Instance N]

    API1 --> R[Redis]
    API2 --> R
    APIN --> R

    API1 --> DB[(MySQL)]
    API2 --> DB
    APIN --> DB

    DB --> OB[Transactional Outbox]
    OB --> K[Kafka]

    API1 --> PG[Payment Gateway]
    API2 --> PG
    APIN --> PG

    K --> W[Background Workers]
    W --> DB
    W --> R
```

### 4.3 Purchase Request Flow

1. User clicks the Buy Ticket button.
2. Load balancer forwards the request to a Node.js API instance.
3. Backend authenticates the user and checks the idempotency key.
4. Backend attempts to reserve inventory using a database transaction.
5. MySQL atomically decreases available inventory and creates a reservation.
6. Backend returns a reservation ID and expiry time.
7. Frontend initiates payment through Razorpay.
8. Razorpay sends the payment result to the backend.
9. Backend verifies the payment and confirms the booking.
10. Background workers process notifications and expired reservations.

### 4.4 Responsibilities of Each Component

**Node.js + Express**
- Handle incoming API requests.
- Authenticate users and validate requests.
- Coordinate inventory reservations.
- Handle payment verification and booking confirmation.

**Redis**
- Cache frequently accessed event information.
- Implement rate limiting.
- Support temporary coordination where appropriate.

**MySQL**
- Maintain authoritative ticket inventory.
- Store reservations and their expiration times.
- Store confirmed bookings and payment records.
- Guarantee inventory consistency through database transactions.

**Kafka**
- Handle asynchronous events.
- Decouple background processing from purchase requests.
- Support notification and activity processing.

**Razorpay**
- Process external payments.
- Provide payment status and confirmation information.

**Background Workers**
- Identify and process expired reservations.
- Release inventory from eligible expired reservations.
- Process asynchronous events and notifications.

### 4.5 Important Architectural Principle

MySQL is the authoritative source of truth for inventory and bookings.

Redis and Kafka improve performance and support asynchronous processing, but neither should independently determine whether a ticket has been successfully sold.

Inventory reservation and booking confirmation must be protected by database consistency rules and transactional operations.


---

## 5. Inventory Management and Concurrency Control

### 5.1 Problem with a Single Inventory Row

A simple implementation stores the available ticket count in one database row:

| event_id | available_tickets |
|---|---:|
| 101 | 10000 |

Every purchase request attempts to update this same row.

Although an atomic conditional update prevents overselling, a large number of concurrent requests competing for the same row can cause database contention.

MySQL must serialize conflicting updates to the same row, potentially reducing throughput during the flash sale.

### 5.2 Inventory Bucketing Strategy

To reduce contention, inventory is divided into multiple independent buckets.

For example:

- Total inventory: 10,000 tickets.
- Number of buckets: 100.
- Initial capacity per bucket: 100 tickets.

Each bucket maintains its own available ticket count.

Instead of directing every purchase request to one inventory row, the backend distributes reservation attempts across multiple buckets.

### 5.3 Inventory Bucket Schema

```sql
CREATE TABLE inventory_buckets (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    event_id BIGINT NOT NULL,
    available_tickets INT NOT NULL,
    UNIQUE KEY unique_event_bucket (event_id, id)
);
```

For an event with 10,000 tickets, 100 inventory buckets are created, each initially containing 100 tickets.

### 5.4 Atomic Inventory Reservation

The backend attempts to reserve a ticket using an atomic conditional update:

```sql
UPDATE inventory_buckets
SET available_tickets = available_tickets - 1
WHERE id = 15
AND event_id = 101
AND available_tickets >= 1;
```

The affected row count determines the result:

- One row affected: Inventory successfully reserved.
- Zero rows affected: The selected bucket has no available tickets.

If the selected bucket is empty, the backend can try another bucket. If all buckets are empty, the request is rejected as sold out.

### 5.5 Transactional Reservation

The inventory decrement and reservation creation must happen in the same MySQL transaction.

This ensures that if reservation creation fails, the inventory decrement is rolled back.

Conceptual transaction:

```sql
BEGIN;

UPDATE inventory_buckets
SET available_tickets = available_tickets - 1
WHERE id = 15
AND event_id = 101
AND available_tickets >= 1;

-- Check that exactly one row was affected.

INSERT INTO reservations (
    user_id,
    event_id,
    bucket_id,
    status,
    expires_at
)
VALUES (
    5001,
    101,
    15,
    'PENDING',
    DATE_ADD(NOW(), INTERVAL 5 MINUTE)
);

COMMIT;
```

If the update affects zero rows, the transaction must not create a reservation.

### 5.6 Overselling Prevention

Each inventory bucket independently enforces the condition that available tickets cannot be decremented below zero.

With 100 buckets containing 100 tickets each:

Total inventory = 100 × 100 = 10,000 tickets.

The combined available inventory across all buckets can never be reserved beyond the initial event capacity, provided all reservation and release operations follow the same transactional rules.

This approach reduces contention compared with updating one inventory row for every purchase request.


---

## 6. Idempotency and Duplicate Request Prevention

### 6.1 Problem

During a flash sale, users may retry purchase requests because of network failures, slow responses or accidental repeated clicks.

For example:

1. A user sends a ticket reservation request.
2. The backend successfully creates a reservation.
3. The response is lost because of a network interruption.
4. The user retries the same request.
5. Without protection, the backend may create another reservation.

This can cause duplicate reservations and unnecessarily consume inventory.

### 6.2 Idempotency Key

To prevent duplicate reservations, every purchase attempt includes a unique idempotency key.

The frontend generates the key:

```javascript
const idempotencyKey = crypto.randomUUID();
```

The key is sent with the reservation request:

```javascript
const response = await axios.post(
  "/api/tickets/reserve",
  {
    eventId: 101,
    quantity: 1
  },
  {
    headers: {
      "Idempotency-Key": idempotencyKey
    }
  }
);
```

The same key must be reused when retrying the same purchase attempt.

A new purchase attempt should use a new key.

### 6.3 Database Protection

The reservation table stores the idempotency key and enforces uniqueness.

```sql
ALTER TABLE reservations
ADD COLUMN idempotency_key VARCHAR(100) NOT NULL,
ADD UNIQUE KEY unique_idempotency_key (idempotency_key);
```

In production, the key should be scoped to the authenticated user and operation, with a corresponding unique constraint.

### 6.4 Request Handling

The backend follows this process:

1. Receive the purchase request and idempotency key.
2. Check whether the key has already been processed.
3. If the key is new, process the reservation.
4. If the key already has a successful result, return the existing reservation.
5. If the request is still processing, return an appropriate in-progress response.
6. If the previous attempt failed, follow a defined retry policy.

The idempotency record and reservation creation must be coordinated transactionally to avoid race conditions between simultaneous retries.

### 6.5 Expected Result

Repeated requests using the same idempotency key must not create multiple reservations or consume additional inventory.

This makes purchase requests safe to retry during network interruptions and high traffic.


---

## 7. Database Design

MySQL is used as the primary database and source of truth for inventory, reservations, bookings and payment records.

### 7.1 Database Tables

The system uses five main tables:

1. **events:** Stores concert details and total ticket capacity.
2. **inventory_buckets:** Divides event inventory into smaller independent buckets.
3. **reservations:** Stores temporary ticket reservations and expiry information.
4. **bookings:** Stores confirmed ticket purchases.
5. **payments:** Stores payment attempts and gateway transaction references.

### 7.2 Table Structure

#### Events

Stores information about each concert.

| Column | Description |
|---|---|
| id | Primary key |
| name | Concert name |
| total_tickets | Total ticket capacity |
| sale_starts_at | Sale start time |
| sale_ends_at | Sale end time |
| status | Upcoming, active or completed |

#### Inventory Buckets

Stores available ticket counts for each inventory bucket.

| Column | Description |
|---|---|
| id | Primary key |
| event_id | Associated event |
| bucket_number | Bucket identifier |
| capacity | Initial bucket capacity |
| available_tickets | Remaining tickets |

#### Reservations

Stores temporary ticket reservations.

| Column | Description |
|---|---|
| id | Reservation ID |
| user_id | User who reserved the ticket |
| event_id | Associated event |
| bucket_id | Inventory bucket |
| idempotency_key | Prevents duplicate purchase attempts |
| status | Pending, confirmed, expired or cancelled |
| expires_at | Reservation expiry time |
| created_at | Reservation creation time |

#### Bookings

Stores confirmed ticket purchases.

| Column | Description |
|---|---|
| id | Booking ID |
| reservation_id | Original reservation |
| user_id | User who purchased the ticket |
| event_id | Associated event |
| status | Confirmed or cancelled |
| created_at | Booking creation time |

#### Payments

Stores payment attempts and transaction details.

| Column | Description |
|---|---|
| id | Payment record ID |
| reservation_id | Associated reservation |
| gateway_payment_id | Payment gateway reference |
| amount | Payment amount |
| status | Pending, successful or failed |
| created_at | Payment creation time |

### 7.3 Database Relationships

- One event has many inventory buckets.
- One event can have many reservations.
- One inventory bucket can be associated with many reservations.
- One reservation can produce at most one booking.
- One reservation can have multiple payment attempts.

A reservation represents a temporary inventory hold, whereas a booking represents a confirmed purchase.

```mermaid
erDiagram
    EVENTS ||--o{ INVENTORY_BUCKETS : contains
    EVENTS ||--o{ RESERVATIONS : has
    INVENTORY_BUCKETS ||--o{ RESERVATIONS : allocated_from
    RESERVATIONS ||--o| BOOKINGS : produces
    RESERVATIONS ||--o{ PAYMENTS : has_attempts

    EVENTS {
        bigint id PK
        varchar name
        int total_tickets
        datetime sale_starts_at
        datetime sale_ends_at
        varchar status
    }

    INVENTORY_BUCKETS {
        bigint id PK
        bigint event_id FK
        int bucket_number
        int capacity
        int available_tickets
    }

    RESERVATIONS {
        bigint id PK
        bigint user_id
        bigint event_id FK
        bigint bucket_id FK
        varchar idempotency_key
        varchar status
        datetime expires_at
    }

    BOOKINGS {
        bigint id PK
        bigint reservation_id FK
        bigint user_id
        bigint event_id FK
        varchar status
    }

    PAYMENTS {
        bigint id PK
        bigint reservation_id FK
        varchar gateway_payment_id
        decimal amount
        varchar status
    }
```

### 7.4 MySQL Schema

#### Events Table

```sql
CREATE TABLE events (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    name VARCHAR(255) NOT NULL,
    total_tickets INT NOT NULL,
    sale_starts_at DATETIME NOT NULL,
    sale_ends_at DATETIME NOT NULL,
    status VARCHAR(30) NOT NULL DEFAULT 'UPCOMING'
);
```

#### Inventory Buckets Table

```sql
CREATE TABLE inventory_buckets (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    event_id BIGINT NOT NULL,
    bucket_number INT NOT NULL,
    capacity INT NOT NULL,
    available_tickets INT NOT NULL,

    UNIQUE KEY unique_event_bucket (event_id, bucket_number),

    CHECK (available_tickets >= 0),
    CHECK (available_tickets <= capacity),

    FOREIGN KEY (event_id) REFERENCES events(id)
);
```

#### Reservations Table

```sql
CREATE TABLE reservations (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    user_id BIGINT NOT NULL,
    event_id BIGINT NOT NULL,
    bucket_id BIGINT NOT NULL,
    idempotency_key VARCHAR(100) NOT NULL,
    status VARCHAR(30) NOT NULL DEFAULT 'PENDING',
    expires_at DATETIME NOT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,

    UNIQUE KEY unique_user_request
        (user_id, event_id, idempotency_key),

    INDEX idx_expired_reservations (status, expires_at),

    FOREIGN KEY (event_id) REFERENCES events(id),
    FOREIGN KEY (bucket_id) REFERENCES inventory_buckets(id)
);
```

#### Bookings Table

```sql
CREATE TABLE bookings (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    reservation_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    event_id BIGINT NOT NULL,
    status VARCHAR(30) NOT NULL DEFAULT 'CONFIRMED',
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,

    UNIQUE KEY unique_reservation_booking (reservation_id),

    FOREIGN KEY (reservation_id) REFERENCES reservations(id),
    FOREIGN KEY (event_id) REFERENCES events(id)
);
```

#### Payments Table

```sql
CREATE TABLE payments (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    reservation_id BIGINT NOT NULL,
    gateway_payment_id VARCHAR(150) UNIQUE,
    amount DECIMAL(10,2) NOT NULL,
    status VARCHAR(30) NOT NULL DEFAULT 'PENDING',
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,

    INDEX idx_reservation_payment (reservation_id),

    FOREIGN KEY (reservation_id) REFERENCES reservations(id)
);
```

### 7.5 Database Indexing Strategy

Indexes are added to improve query performance and enforce uniqueness.

| Index | Purpose |
|---|---|
| unique_event_bucket | Identifies a bucket within an event |
| unique_user_request | Prevents duplicate reservation requests |
| idx_expired_reservations | Helps workers find expired reservations |
| unique_reservation_booking | Prevents multiple bookings for one reservation |
| gateway_payment_id | Prevents duplicate payment references |

### 7.6 Database Consistency

The database is responsible for maintaining inventory correctness.

- Inventory decrements and reservation creation happen in the same transaction.
- Available ticket counts must never become negative.
- A reservation can produce at most one booking.
- Duplicate purchase requests are controlled through idempotency keys.
- Expired reservations must release their inventory through a transactional operation.


---

## 8. Reservation API and Purchase Flow

### 8.1 Reservation Endpoint

When a user clicks the Buy Ticket button, the frontend sends a reservation request.

**Endpoint:**

```http
POST /api/events/:eventId/reservations
```

**Headers:**

```http
Authorization: Bearer <access_token>
Idempotency-Key: abc-123-xyz
Content-Type: application/json
```

**Request Body:**

```json
{
    "quantity": 1
}
```

The initial design supports one ticket per purchase request.

### 8.2 Reservation Processing Flow

The backend follows these steps:

1. Authenticate the user using JWT.
2. Validate the event, sale window and requested quantity.
3. Check the idempotency key to identify duplicate requests.
4. Select an inventory bucket.
5. Start a MySQL database transaction.
6. Atomically decrement the available ticket count.
7. Create a reservation with a five-minute expiry time.
8. Commit the transaction.
9. Return the reservation ID and expiry time to the frontend.

### 8.3 Atomic Inventory Reservation

Inventory decrement and reservation creation must happen within the same database transaction.

Example:

```sql
START TRANSACTION;

UPDATE inventory_buckets
SET available_tickets = available_tickets - 1
WHERE id = 15
AND available_tickets >= 1;

-- Check affected rows.
-- If zero rows were affected, rollback and try another bucket.

INSERT INTO reservations (
    user_id,
    event_id,
    bucket_id,
    idempotency_key,
    status,
    expires_at
)
VALUES (
    5001,
    101,
    15,
    'abc-123-xyz',
    'PENDING',
    DATE_ADD(UTC_TIMESTAMP(), INTERVAL 5 MINUTE)
);

COMMIT;
```

If the inventory update fails or no tickets are available in the selected bucket, the transaction must not create a reservation.

If reservation creation fails, the transaction rolls back the inventory decrement.

### 8.4 Successful Reservation Response

```json
{
    "success": true,
    "message": "Ticket reserved successfully",
    "reservation": {
        "id": 501,
        "eventId": 101,
        "status": "PENDING",
        "expiresAt": "2026-12-10T10:35:00Z"
    }
}
```

### 8.5 Sold-Out Response

If all inventory buckets are exhausted, the backend returns:

```json
{
    "success": false,
    "message": "Sorry, tickets are sold out"
}
```

### 8.6 Transaction Guarantees

- Inventory decrement and reservation creation are atomic.
- Failed reservation creation does not permanently consume inventory.
- Conditional updates prevent negative inventory.
- Idempotency keys prevent duplicate reservations.
- A reservation is returned only after the transaction commits successfully.

### 8.7 Production Considerations

The production implementation must also:

- Distribute reservation attempts across inventory buckets.
- Use a bounded number of bucket attempts instead of retrying indefinitely.
- Handle duplicate idempotency keys using database uniqueness constraints.
- Validate the sale window using trusted server or database time.
- Return the existing reservation when a successful request is retried.


## 9. Reservation Expiry and Inventory Recovery

When a user reserves a ticket but does not complete payment within the 5-minute reservation window, the system must release that ticket back into available inventory.

A background worker handles expired reservations.

### 9.1 Reservation Lifecycle

A reservation can have the following statuses:

| Status | Description |
|---|---|
| PENDING | Ticket is temporarily reserved and awaiting payment. |
| CONFIRMED | Payment was verified and the booking was confirmed. |
| EXPIRED | Reservation expired before successful payment. |
| CANCELLED | Reservation was cancelled and its inventory was released. |

### 9.2 Expiry Processing Flow

1. A background worker periodically checks for expired reservations.
2. It selects reservations with `PENDING` status and an expired `expires_at` timestamp.
3. It locks the selected reservation rows.
4. It changes their status from `PENDING` to `EXPIRED`.
5. It increments the corresponding inventory bucket.
6. It commits the transaction.

The reservation status update and inventory restoration must happen in the same database transaction.

### 9.3 Finding Expired Reservations

We use MySQL 8's `FOR UPDATE SKIP LOCKED` to allow multiple expiry workers to process different batches without waiting for rows already locked by another worker.

```sql
START TRANSACTION;

SELECT id, bucket_id
FROM reservations
WHERE status = 'PENDING'
  AND expires_at <= UTC_TIMESTAMP()
ORDER BY expires_at
LIMIT 500
FOR UPDATE SKIP LOCKED;
```

The worker retrieves the selected reservation IDs and bucket IDs.

For each selected reservation, it performs the following operations within the same transaction:

```sql
UPDATE reservations
SET status = 'EXPIRED'
WHERE id = ?
  AND status = 'PENDING'
  AND expires_at <= UTC_TIMESTAMP();
```

Only if exactly one row was updated should the worker restore the inventory:

```sql
UPDATE inventory_buckets
SET available_tickets = available_tickets + 1
WHERE id = ?;
```

After processing the batch:

```sql
COMMIT;
```

If any operation fails, the worker rolls back the transaction.

### 9.4 Preventing Double Inventory Release

Consider a reservation that has expired.

Two background workers might attempt to process it at approximately the same time.

Without proper coordination, both workers could increment the inventory, making one ticket appear available twice.

We prevent this using:

- Row-level locking with `FOR UPDATE SKIP LOCKED`.
- A conditional status transition from `PENDING` to `EXPIRED`.
- Inventory restoration only when that transition successfully updates one row.
- A single transaction for the status change and inventory increment.

Because the reservation can transition from `PENDING` to `EXPIRED` only once, its inventory can only be restored once.

### 9.5 Handling Payment and Expiry Race Conditions

A payment confirmation and reservation expiry can happen at nearly the same time.

For example:

1. A user completes payment near the end of the reservation window.
2. The expiry worker attempts to expire the reservation.
3. The payment webhook arrives at approximately the same time.

To handle this safely, both operations must lock the reservation row and check its current status.

**Payment confirmation:**

- Verify the payment with the payment gateway.
- Lock the reservation row.
- Confirm that its status is still `PENDING`.
- Confirm that its expiry time has not passed.
- Change its status to `CONFIRMED`.
- Create the booking in the same transaction.

**Reservation expiry:**

- Lock the reservation row.
- Confirm that its status is still `PENDING`.
- Confirm that its expiry time has passed.
- Change its status to `EXPIRED`.
- Restore inventory in the same transaction.

Only one operation can successfully transition the reservation from `PENDING`.

If the payment succeeds after the reservation has expired, the system must not blindly confirm the booking. It should initiate a refund or void the payment, depending on the payment gateway's capabilities.

### 9.6 Worker Reliability and Scalability

The expiry worker should:

- Process reservations in small batches, such as 500 records.
- Use the existing `(status, expires_at)` index.
- Support multiple worker instances.
- Use `FOR UPDATE SKIP LOCKED` to avoid processing the same locked rows.
- Retry transient database failures safely.
- Log failed processing attempts for monitoring.

The worker can run periodically, for example every second.

Inventory might not become available at the exact expiry timestamp because the worker processes expired reservations asynchronously. This can cause a short delay in releasing tickets, but it must never cause overselling.

### 9.7 Important Design Guarantees

- Expired reservations release inventory exactly once.
- Inventory restoration and reservation status changes are atomic.
- Multiple workers can process expiry batches safely.
- Payment confirmation and expiry cannot both successfully transition the same reservation.
- Late successful payments are handled through compensation, such as refunds.
- The system maintains inventory consistency even when workers retry or restart.


## 10. Payment Processing and Booking Confirmation

After a successful reservation, the user must complete payment within the reservation's 5-minute validity period.

A reservation is not considered a confirmed booking until the backend verifies successful payment.

Razorpay is used as an example payment gateway.

### 10.1 Payment Processing Flow

1. User successfully reserves a ticket.
2. Backend creates a payment order associated with the reservation.
3. Backend returns the payment order details to the frontend.
4. Frontend opens the Razorpay checkout.
5. User completes the payment.
6. Razorpay sends a webhook notification to the backend.
7. Backend verifies the webhook signature and payment details.
8. Backend checks the reservation status and expiry time.
9. If the reservation is still valid, the backend confirms the reservation and creates the booking in a MySQL transaction.
10. The system publishes a booking-confirmed event for asynchronous processing.

### 10.2 Payment Order Creation

The backend creates a payment order using the payment gateway's API.

The order should contain:

- Reservation ID as a reference.
- Expected payment amount.
- Currency.
- A unique gateway order ID.

The gateway order ID is stored in the `payments` table.

Example payment record:

```sql
INSERT INTO payments (
    reservation_id,
    gateway_order_id,
    amount,
    status
)
VALUES (
    501,
    'order_gateway_123',
    2500.00,
    'PENDING'
);
```

The payment order should be created outside the MySQL transaction used for inventory reservation. Network calls to external payment gateways should not be made while holding database locks.

If order creation fails, the reservation remains subject to its expiry time. The user can retry payment order creation while the reservation is valid.

### 10.3 Payment Webhook Verification

The payment gateway sends a webhook to an endpoint such as:

```http
POST /api/payments/webhook
```

The backend must:

1. Read the raw request body.
2. Verify the webhook signature using the gateway's webhook secret.
3. Validate the event type.
4. Identify the payment and associated order.
5. Verify the amount, currency, and reservation association.
6. Process the event idempotently.

The backend must never rely only on frontend payment-success data.

Duplicate webhook deliveries are possible. Therefore, the same successful payment event must not create multiple bookings or update inventory more than once.

### 10.4 Confirming a Booking

After successful payment verification, the backend starts a MySQL transaction.

It locks the reservation row and checks whether:

- The reservation exists.
- Its status is `PENDING`.
- Its expiry time has not passed.
- The payment belongs to the expected reservation.
- The payment amount and currency match the expected values.

If all checks pass, the backend:

1. Updates the payment status to `SUCCESS`.
2. Changes the reservation status to `CONFIRMED`.
3. Creates a booking associated with the reservation.
4. Writes a booking-confirmed event to the transactional outbox.
5. Commits the transaction.

Example:

```sql
START TRANSACTION;

SELECT id, status, expires_at
FROM reservations
WHERE id = 501
FOR UPDATE;

-- Application verifies that:
-- status = 'PENDING'
-- expires_at > UTC_TIMESTAMP()
-- payment details are valid.

UPDATE payments
SET status = 'SUCCESS'
WHERE id = 1001
  AND reservation_id = 501;

UPDATE reservations
SET status = 'CONFIRMED'
WHERE id = 501
  AND status = 'PENDING'
  AND expires_at > UTC_TIMESTAMP();

-- Application must verify that exactly one
-- reservation row was updated.

INSERT INTO bookings (
    reservation_id,
    user_id,
    event_id,
    status
)
VALUES (
    501,
    5001,
    101,
    'CONFIRMED'
);

-- Insert a booking-confirmed event into
-- the transactional outbox here.

COMMIT;
```

The application must roll back if any required operation fails.

The unique constraint on `bookings.reservation_id` ensures that one reservation cannot create multiple bookings.

### 10.5 Handling Expired Reservations with Successful Payments

A payment may succeed at the gateway after the reservation has expired.

For example:

- The user starts payment before the reservation expires.
- The gateway processes the payment slowly.
- The payment succeeds after the reservation has expired.
- The expiry worker has already released the ticket.

In this situation, the backend must not confirm the expired reservation because its ticket may already have been reserved by another user.

Instead, the system should:

1. Record the successful gateway payment.
2. Keep the reservation expired.
3. Initiate a refund or void the payment, depending on gateway capabilities.
4. Record the refund status for reconciliation.
5. Notify the user about the payment outcome.

This prevents the system from selling the same ticket twice.

### 10.6 Handling Duplicate Webhooks

Payment gateways may retry webhook delivery if they do not receive a successful response.

To handle duplicate events safely:

- Store the gateway event ID or another unique event identifier.
- Add a unique database constraint for that identifier.
- Process each event only once.
- Make payment status transitions conditional.
- Use the unique booking constraint to prevent duplicate bookings.

Example schema change:

```sql
ALTER TABLE payments
ADD COLUMN gateway_order_id VARCHAR(150),
ADD UNIQUE KEY unique_gateway_order_id (gateway_order_id);
```

For webhook deduplication, maintain a separate event table:

```sql
CREATE TABLE payment_webhook_events (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    gateway_event_id VARCHAR(150) NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    processed_at DATETIME DEFAULT NULL,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY unique_gateway_event (gateway_event_id)
);
```

The webhook event record and the corresponding database state changes should be committed transactionally. If processing fails, the transaction should roll back so the event can be retried.

### 10.7 Asynchronous Booking Notifications

After booking confirmation, other operations can happen asynchronously:

- Send booking confirmation email.
- Send SMS or push notification.
- Generate ticket details.
- Update analytics.
- Publish booking activity events.

These operations should not delay the critical booking transaction.

The transactional outbox pattern is used to reliably publish booking events to Kafka after the database transaction commits.

### 10.8 Important Design Guarantees

- A reservation becomes a booking only after payment verification.
- Frontend responses are not trusted as proof of payment.
- Duplicate payment webhooks do not create duplicate bookings.
- One reservation can produce at most one booking.
- Expired reservations cannot be confirmed blindly.
- Late successful payments are handled through refunds or other compensation.
- Payment and booking state changes are committed transactionally.
- Notifications and other non-critical operations run asynchronously.


## 11. Transactional Outbox Pattern and Kafka Integration

After a booking is confirmed, the system needs to publish events to Kafka for asynchronous processing.

For example:

- Booking confirmation notifications.
- Email and SMS delivery.
- Ticket generation.
- Analytics and reporting.
- Booking activity tracking.

Publishing events directly to Kafka after a database transaction introduces a dual-write problem.

### 11.1 The Dual-Write Problem

Consider this sequence:

1. MySQL successfully commits a booking.
2. The application attempts to publish `BOOKING_CONFIRMED` to Kafka.
3. Kafka is temporarily unavailable.
4. The event is lost even though the booking exists.

The booking is saved, but downstream services never receive the event.

We solve this using the **Transactional Outbox Pattern**.

### 11.2 How the Outbox Pattern Works

Instead of publishing directly to Kafka inside the booking API:

1. The backend starts a MySQL transaction.
2. It updates the reservation status to `CONFIRMED`.
3. It updates the payment status to `SUCCESS`.
4. It inserts the booking record.
5. It inserts a corresponding event into the `outbox_events` table.
6. It commits the transaction.

The booking and its event are persisted atomically.

A separate background publisher reads pending events from the outbox table and publishes them to Kafka.

### 11.3 Outbox Table Design

```sql
CREATE TABLE outbox_events (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    event_id VARCHAR(100) NOT NULL,
    aggregate_type VARCHAR(100) NOT NULL,
    aggregate_id BIGINT NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    payload JSON NOT NULL,
    status VARCHAR(30) NOT NULL DEFAULT 'PENDING',
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    published_at DATETIME DEFAULT NULL,

    UNIQUE KEY unique_event_id (event_id),
    INDEX idx_outbox_status_created (status, created_at)
);
```

Column descriptions:

| Column | Purpose |
|---|---|
| event_id | Unique identifier for the event. |
| aggregate_type | Entity type, such as BOOKING. |
| aggregate_id | ID of the associated booking. |
| event_type | Event name, such as BOOKING_CONFIRMED. |
| payload | Event data stored as JSON. |
| status | Publication status. |
| created_at | Event creation timestamp. |
| published_at | Successful publication timestamp. |

### 11.4 Saving the Event with the Booking

The booking transaction also inserts an outbox event.

```sql
START TRANSACTION;

-- Confirm reservation.
UPDATE reservations
SET status = 'CONFIRMED'
WHERE id = 501
  AND status = 'PENDING';

-- Application verifies exactly one row was updated.

-- Update payment.
UPDATE payments
SET status = 'SUCCESS'
WHERE id = 1001
  AND reservation_id = 501;

-- Create booking.
INSERT INTO bookings (
    reservation_id,
    user_id,
    event_id,
    status
)
VALUES (
    501,
    5001,
    101,
    'CONFIRMED'
);

-- Save event in the same transaction.
INSERT INTO outbox_events (
    event_id,
    aggregate_type,
    aggregate_id,
    event_type,
    payload
)
VALUES (
    'evt-booking-501',
    'BOOKING',
    501,
    'BOOKING_CONFIRMED',
    JSON_OBJECT(
        'reservationId', 501,
        'userId', 5001,
        'eventId', 101
    )
);

COMMIT;
```

If any operation fails, the transaction rolls back. This ensures that a booking cannot be committed without its corresponding outbox event.

### 11.5 Outbox Publisher

A separate Node.js background worker periodically fetches pending events.

Its responsibilities are:

1. Read unpublished events from MySQL.
2. Publish each event to Kafka.
3. Wait for Kafka's acknowledgment.
4. Mark the event as `PUBLISHED`.
5. Retry transient failures.

Simplified publishing logic:

```js
async function publishOutboxEvents() {
  const events = await getPendingOutboxEvents();

  for (const event of events) {
    try {
      await kafkaProducer.send({
        topic: "booking-events",
        messages: [
          {
            key: String(event.aggregate_id),
            value: JSON.stringify({
              eventId: event.event_id,
              eventType: event.event_type,
              payload: event.payload
            })
          }
        ]
      });

      await markEventAsPublished(event.id);
    } catch (error) {
      console.error("Failed to publish event:", error);
      // Leave the event pending for retry.
    }
  }
}
```

This is simplified application logic. A production publisher should also claim events safely when multiple publisher instances run concurrently.

For example, it can use MySQL 8 `FOR UPDATE SKIP LOCKED` with short transactions to claim batches of pending events. It should not hold database row locks while waiting for Kafka.

### 11.6 Handling Duplicate Event Publication

There is an important failure scenario:

1. Publisher sends an event to Kafka.
2. Kafka successfully acknowledges it.
3. Publisher crashes before updating the outbox status.
4. Publisher restarts and sends the same event again.

This can produce duplicate messages.

The transactional outbox pattern provides reliable event delivery, but it does not guarantee exactly-once delivery across MySQL and Kafka.

We handle this using idempotent consumers.

Each event has a unique `event_id`. Consumers maintain a record of processed event IDs and ignore events they have already processed.

Example consumer deduplication table:

```sql
CREATE TABLE processed_events (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    event_id VARCHAR(100) NOT NULL,
    processed_at DATETIME DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY unique_processed_event (event_id)
);
```

The consumer should record the event ID and apply its database changes in the same transaction. This prevents duplicate processing when the same event is delivered again.

For external actions such as sending emails, use provider idempotency support where available or maintain delivery records and retry carefully.

### 11.7 Kafka Consumers

Different consumer groups can process booking events independently.

For example:

| Consumer | Responsibility |
|---|---|
| Notification Consumer | Sends booking confirmation emails and SMS. |
| Ticket Consumer | Generates ticket details or QR codes. |
| Analytics Consumer | Updates sales and booking metrics. |

Kafka allows these consumers to process events asynchronously without slowing down the critical reservation and booking APIs.

### 11.8 Failure Handling

| Failure | System behavior |
|---|---|
| MySQL transaction fails | Booking and outbox event both roll back. |
| Kafka is unavailable | Events remain pending in MySQL. |
| Publisher crashes before publishing | Event remains available for retry. |
| Publisher crashes after Kafka acknowledgment | Event may be published again; consumer deduplication handles it. |
| Consumer crashes | Kafka can redeliver the uncommitted message. |
| Consumer receives duplicate event | Processed event ID prevents duplicate database effects. |

### 11.9 Important Design Guarantees

- Booking and event creation are atomic within MySQL.
- Kafka downtime does not cause booking events to be lost.
- Pending events can be retried after publisher failures.
- Duplicate event delivery is handled through idempotent consumers.
- Background processing does not block the booking API.
- Multiple publishers and consumers can scale horizontally.

**Key principle:** MySQL remains the source of truth for bookings. Kafka distributes events, while the transactional outbox ensures that committed booking changes have corresponding events waiting to be published.


## 12. Redis Caching, Rate Limiting, and Flash-Sale Traffic Protection

The flash-sale system must handle approximately 50,000 concurrent purchase attempts while making 10,000 tickets available within a short sale window.

Sending every incoming request directly to MySQL can create unnecessary database load and increase contention.

Redis is introduced to reduce repeated database reads, enforce rate limits, and support temporary coordination.

MySQL remains the authoritative source of truth for inventory and bookings.

### 12.1 Redis Responsibilities

Redis is used for:

- Caching event information.
- Caching relatively static event details.
- API rate limiting.
- Preventing excessive requests from individual users.
- Storing temporary sale coordination data.
- Managing short-lived admission or queue tokens, if required.

Redis is not the final authority for ticket availability. Every successful reservation must still be validated and committed through MySQL.

### 12.2 Event Information Caching

Event information such as event name, venue, sale start time, and ticket price can be cached in Redis.

Example Redis key:

```text
event:101
```

Example cached value:

```json
{
  "id": 101,
  "name": "Live Concert",
  "totalTickets": 10000,
  "status": "ACTIVE"
}
```

When a user requests event details:

1. Backend checks Redis.
2. If the data exists, it returns the cached result.
3. If the data is missing, backend fetches it from MySQL.
4. Backend stores the result in Redis with an appropriate TTL.
5. Backend returns the event information.

This reduces repeated database reads during high traffic.

Example Node.js logic:

```js
async function getEvent(eventId) {
  const cacheKey = `event:${eventId}`;

  const cachedEvent = await redis.get(cacheKey);

  if (cachedEvent) {
    return JSON.parse(cachedEvent);
  }

  const event = await eventRepository.findById(eventId);

  if (!event) {
    return null;
  }

  await redis.set(
    cacheKey,
    JSON.stringify(event),
    "EX",
    60
  );

  return event;
}
```

The TTL should be selected based on how frequently event information changes. Important changes, such as sale status, should also trigger cache invalidation or refresh.

### 12.3 Rate Limiting

During a flash sale, some clients may repeatedly send requests because of impatient users, automated scripts, or malicious traffic.

Rate limiting helps protect the application.

Example policies:

| API | Example limit |
|---|---|
| Event details | 60 requests per minute per user |
| Reservation API | 3 attempts per second per user |
| Payment order API | 5 attempts per minute per reservation |

These are initial policy examples, not fixed production limits. They should be tuned through load testing and user-experience requirements.

Rate limits should primarily use authenticated user IDs rather than only IP addresses, because multiple legitimate users may share an IP.

For unauthenticated traffic, IP-based limits can provide an additional layer of protection.

### 12.4 Redis-Based Rate Limiting

A Redis counter with an expiry can implement a simple fixed-window rate limiter.

Example:

```js
async function isRateLimited(userId) {
  const key = `rate:reservation:${userId}`;

  const count = await redis.incr(key);

  if (count === 1) {
    await redis.expire(key, 1);
  }

  return count > 3;
}
```

If the user exceeds the configured limit, the API responds with:

```http
HTTP/1.1 429 Too Many Requests
```

This example uses a fixed one-second window. A production implementation should use an atomic Redis script or a well-tested rate-limiting library so counter creation and expiry cannot become inconsistent.

For smoother traffic control, a token-bucket or sliding-window algorithm can also be used.

### 12.5 Flash-Sale Traffic Protection

Rate limiting alone does not guarantee that the system can handle 50,000 concurrent users.

We also introduce the following protections:

**1. Load Balancer**

Distributes incoming requests across multiple Node.js API instances.

**2. Admission Control**

An optional virtual waiting room can control how many users are admitted to the reservation API at a time.

**3. Rate Limiting**

Prevents individual users from repeatedly consuming application resources.

**4. Bounded Database Retries**

If an inventory bucket is empty, the application tries another bucket only a limited number of times.

**5. Database Connection Pooling**

Each API instance uses a controlled connection pool to avoid creating excessive database connections.

**6. Request Timeouts**

Requests that exceed reasonable processing limits are terminated or handled with a retryable response.

### 12.6 Optional Waiting Room

If incoming traffic exceeds the system's safe processing capacity, a waiting room can temporarily control admission.

Possible flow:

1. User enters the flash-sale page.
2. User receives a queue or admission token.
3. The system controls how many users can enter the reservation flow.
4. Admitted users receive permission to attempt a reservation.
5. Backend validates the token before processing the reservation.

Queue admission must not guarantee ticket availability. Users still compete for inventory through the atomic MySQL reservation transaction.

The queue is a traffic-management mechanism, not an inventory allocation mechanism.

### 12.7 Redis Failure Handling

Redis should not become a single point of failure.

If Redis becomes unavailable:

- Event-detail cache misses can fall back to MySQL, subject to database protection.
- Rate limiting can fall back to a conservative application-level or gateway-level policy.
- Temporary coordination features can pause or degrade safely.
- Reservation correctness remains protected by MySQL transactions.

If the database is already under heavy load, the system should not send unlimited cache-miss traffic directly to MySQL. It should apply admission control and return a temporary retryable response when necessary.

### 12.8 Important Design Guarantees

- Frequently accessed event data is served from Redis when available.
- Excessive reservation attempts are rate-limited.
- The application can distribute traffic across multiple API instances.
- Optional waiting-room admission protects database capacity.
- Inventory correctness does not depend on Redis.
- Redis failure does not permit overselling.
- Database retries and connection usage are bounded.

**Key principle:** Redis protects the system from unnecessary work, while MySQL guarantees inventory correctness.


## 13. Handling 50,000 Concurrent Requests and Database Scalability

The system is designed around an initial workload assumption of:

- 50,000 concurrent users attempting to purchase tickets.
- 10,000 tickets available.
- A 3-second initial sale window.
- One ticket per reservation request.

The primary challenge is processing high request volume without overwhelming the database or compromising inventory consistency.

### 13.1 Horizontal Scaling of Node.js APIs

The application uses multiple stateless Node.js and Express instances behind a load balancer.

Example:

```text
                  Users
                    |
                    v
              Load Balancer
                    |
          +---------+---------+
          |         |         |
          v         v         v
        API 1     API 2     API N
          |         |         |
          +---------+---------+
                    |
              Redis / MySQL
```

Each API instance can independently process requests.

Because application instances do not store critical reservation state in local memory, requests can be handled by different instances without losing consistency.

This allows horizontal scaling based on incoming traffic.

### 13.2 Inventory Bucketing

A single inventory row can become a database hotspot because every reservation attempts to update the same row.

To reduce contention, the 10,000 tickets are divided into 100 inventory buckets.

Each bucket initially contains 100 tickets.

| Property | Value |
|---|---:|
| Total tickets | 10,000 |
| Number of buckets | 100 |
| Tickets per bucket | 100 |

Each reservation attempts an atomic conditional update against one bucket.

```sql
UPDATE inventory_buckets
SET available_tickets = available_tickets - 1
WHERE id = ?
  AND available_tickets >= 1;
```

If one row is updated, the ticket has been allocated within the current transaction.

If zero rows are updated, the bucket is empty or unavailable, and the application can try another bucket.

The inventory update and reservation insertion must happen in the same transaction.

### 13.3 Distributing Requests Across Buckets

The application should avoid sending all requests to the same bucket.

Possible bucket-selection strategies include:

- Random bucket selection.
- Round-robin bucket selection.
- Hash-based bucket selection.
- Randomized starting points followed by bounded attempts.

For this design, randomized bucket selection with bounded retries is a reasonable starting point.

The application must stop retrying when its configured attempt limit is reached.

It should not repeatedly scan all buckets for every failed request.

A bounded retry limit protects the database from excessive queries when inventory is nearly exhausted.

### 13.4 Database Connection Pooling

Creating a new MySQL connection for every request is expensive.

Each Node.js instance should use a connection pool.

Benefits:

- Reuses existing database connections.
- Reduces connection creation overhead.
- Controls the number of concurrent database operations.
- Prevents uncontrolled connection growth.

Connection-pool sizes must be configured across all application instances.

For example, if there are 10 API instances and each allows 50 database connections, the database may receive up to 500 application connections.

The total connection limit must remain within the database's capacity.

### 13.5 Keep Database Transactions Short

Long-running transactions increase lock contention and reduce throughput.

The reservation transaction should contain only the critical operations:

1. Select or attempt an inventory bucket.
2. Atomically decrement available inventory.
3. Insert the reservation.
4. Commit.

Avoid performing these operations while holding database locks:

- Payment gateway API calls.
- Sending emails.
- Sending SMS.
- Publishing directly to Kafka.
- Other external network requests.

These operations should happen outside the critical transaction or asynchronously.

### 13.6 Bounded Retries and Deadlock Handling

Under high concurrency, database transactions may encounter:

- Deadlocks.
- Lock wait timeouts.
- Temporary database errors.
- Empty inventory buckets.

The application should use bounded retries with a small randomized delay for retryable database errors.

Example:

```js
async function reserveWithRetries(eventId, userId, idempotencyKey) {
  const maxAttempts = 5;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      return await reserveFromAvailableBucket({
        eventId,
        userId,
        idempotencyKey
      });
    } catch (error) {
      if (!isRetryableDatabaseError(error)) {
        throw error;
      }

      if (attempt === maxAttempts) {
        throw error;
      }

      const delay = Math.floor(Math.random() * 50) + 10;

      await new Promise(resolve => setTimeout(resolve, delay));
    }
  }
}
```

This is illustrative pseudocode. Production code should distinguish an empty bucket from a retryable database error and should never blindly retry a transaction whose outcome is uncertain without first resolving its idempotency key.

### 13.7 Database Indexing

Indexes help the database locate records efficiently.

Important indexes include:

| Table | Index | Purpose |
|---|---|---|
| inventory_buckets | `(event_id, bucket_number)` UNIQUE | Locate event buckets. |
| reservations | `(user_id, event_id, idempotency_key)` UNIQUE | Prevent duplicate requests. |
| reservations | `(status, expires_at)` | Find expired reservations. |
| bookings | `(reservation_id)` UNIQUE | Prevent duplicate bookings. |
| payments | `(gateway_payment_id)` UNIQUE | Identify gateway payments. |
| outbox_events | `(status, created_at)` | Find unpublished events. |

Indexes should be validated with actual query plans and production-like workloads because unnecessary indexes increase write overhead.

### 13.8 Read and Write Separation

Read-heavy operations, such as retrieving event information, can be served from Redis.

If required, MySQL read replicas can handle suitable read queries.

However, critical operations must use the authoritative database primary:

- Inventory reservation.
- Reservation confirmation.
- Inventory restoration.
- Booking creation.
- Payment state transitions.

Do not use potentially stale replica data to decide whether a ticket can be reserved.

### 13.9 Backpressure and Overload Protection

The system must avoid accepting more database work than it can safely process.

Possible protections:

- Load-balancer request limits.
- API rate limiting.
- Waiting-room admission control.
- Bounded application queues.
- Database connection-pool limits.
- Request timeouts.
- Temporary `503 Service Unavailable` responses when capacity is exhausted.

When overloaded, the system should reject or defer excess work rather than allow unlimited requests to accumulate.

### 13.10 Load Testing Strategy

The proposed workload must be validated through load testing before claiming the system can meet the target.

Test scenarios:

| Scenario | Purpose |
|---|---|
| 10,000 concurrent requests | Measure normal flash-sale behavior. |
| 50,000 concurrent requests | Test the target traffic assumption. |
| All 10,000 tickets reserved | Verify sold-out behavior. |
| More than 10,000 reservation attempts | Verify no overselling. |
| Duplicate requests | Verify idempotency. |
| MySQL latency increase | Measure degradation behavior. |
| Redis unavailable | Verify fallback behavior. |
| API instance failure | Verify horizontal resilience. |

Important metrics:

- Requests per second.
- Successful reservations.
- Failed reservation attempts.
- API p50, p95, and p99 latency.
- MySQL transaction latency.
- Database lock waits and deadlocks.
- Connection-pool utilization.
- Redis latency and error rate.
- Number of tickets allocated.
- Number of duplicate booking attempts.

### 13.11 Important Design Guarantees

- API instances can scale horizontally.
- Inventory updates are distributed across multiple bucket rows.
- Database transactions remain short.
- Database connections are controlled through pooling.
- Retry attempts are bounded.
- Critical inventory decisions use the MySQL primary.
- Excess traffic is controlled through backpressure.
- Load testing validates throughput and correctness.

**Key principle:** Horizontal scaling handles incoming requests, inventory bucketing reduces database contention, and atomic MySQL transactions protect inventory correctness.


## 14. Failure Scenarios, Fault Tolerance, and Recovery

A flash-sale system must remain reliable even when individual components fail.

The system should prevent overselling, preserve confirmed bookings, and recover safely from temporary infrastructure failures.

### 14.1 API Instance Failure

**Scenario:**

A Node.js API instance crashes while processing reservation requests.

**Solution:**

- The load balancer detects the unhealthy instance.
- New requests are routed to healthy instances.
- Since API instances are stateless, another instance can process subsequent requests.
- Reservation state is maintained in MySQL rather than application memory.

If the API crashes during a database transaction, MySQL rolls back an uncommitted transaction when the connection closes.

If the transaction committed but the response was lost, the client can retry using the same idempotency key and retrieve the existing reservation.

### 14.2 MySQL Failure

**Scenario:**

The MySQL primary becomes unavailable during the flash sale.

**Solution:**

- Stop accepting new reservation writes while the database is unavailable.
- Return a temporary service-unavailable response.
- Use database health checks and monitoring.
- Restore service through the configured database failover process.
- Retry requests only after database health is restored.

A highly available MySQL deployment can use replication and automated or controlled failover.

However, failover must account for replication lag and possible loss of recently acknowledged transactions.

The system must not assume that every replica contains every committed write unless the replication and acknowledgment guarantees support that assumption.

Inventory reservation should remain unavailable until the new primary is safe to accept writes.

### 14.3 Redis Failure

**Scenario:**

Redis becomes unavailable during the sale.

**Solution:**

- Cached event information can fall back to MySQL when database capacity allows.
- Rate limiting can fall back to gateway-level or application-level protection.
- Temporary queue functionality may be paused or degraded.
- Reservation correctness remains protected by MySQL transactions.

Redis failure must never cause the application to assume that more tickets are available.

### 14.4 Kafka Failure

**Scenario:**

Kafka becomes temporarily unavailable after a booking is confirmed.

**Solution:**

- The booking transaction remains committed in MySQL.
- The corresponding event remains in the outbox table.
- The outbox publisher retries publication after Kafka becomes available.
- Consumers resume processing pending messages.

This prevents Kafka downtime from losing booking events.

### 14.5 Payment Gateway Failure

**Scenario:**

The payment gateway is unavailable or responds slowly.

**Solution:**

- Do not confirm the booking without verified payment.
- Keep the reservation pending until its expiry time.
- Allow payment-order creation to be retried while the reservation is valid.
- Use payment gateway timeouts.
- Reconcile uncertain payment outcomes using gateway APIs and webhooks.

If payment succeeds but the webhook is delayed, the backend should retrieve or verify the payment status with the gateway before making a final decision.

If the reservation has already expired and inventory has been released, a successful late payment must be refunded or otherwise compensated.

### 14.6 Background Worker Failure

**Scenario:**

An expiry worker or outbox publisher crashes.

**Solution:**

For reservation expiry:

- Unprocessed expired reservations remain in MySQL.
- Another worker can process them.
- Row-level locking and conditional status transitions prevent duplicate inventory restoration.

For outbox publishing:

- Unpublished events remain in MySQL.
- Another publisher can retry them.
- Consumers deduplicate events using their unique event IDs.

Workers should be restartable and safe to execute repeatedly.

### 14.7 Network Failure During Reservation

**Scenario:**

The user submits a reservation request, but the network connection drops before the response reaches the browser.

The backend may already have committed the reservation.

**Solution:**

- The frontend retries using the same idempotency key.
- The backend checks for an existing reservation.
- If the reservation exists, it returns the existing result.
- It does not decrement inventory again.

This is why idempotency is critical for high-concurrency purchase flows.

### 14.8 Failure Recovery Matrix

| Component | Failure | Recovery strategy |
|---|---|---|
| Node.js API | Instance crash | Load balancer routes traffic to healthy instances. |
| MySQL | Primary unavailable | Failover to a safe primary; temporarily reject writes. |
| Redis | Cache unavailable | Controlled fallback and degraded functionality. |
| Kafka | Broker unavailable | Keep events in the outbox and retry. |
| Payment gateway | Timeout or outage | Verify payment status and retry safely. |
| Expiry worker | Worker crash | Another worker processes pending expired reservations. |
| Outbox publisher | Publisher crash | Pending events are published after restart. |
| Client network | Response lost | Retry using the same idempotency key. |

### 14.9 Graceful Degradation

When the system is under severe load or infrastructure is partially unavailable, non-critical functionality can be temporarily degraded.

Examples:

- Disable non-essential analytics.
- Delay email and SMS notifications.
- Serve cached event details where safe.
- Pause waiting-room admission if downstream capacity is unavailable.
- Reject new reservations temporarily when MySQL cannot safely process writes.

The system should prioritize:

1. Inventory consistency.
2. Payment and booking correctness.
3. Reservation processing.
4. Notifications and analytics.

### 14.10 Important Design Guarantees

- An API instance failure does not lose committed reservation state.
- A lost HTTP response does not create duplicate reservations.
- Redis failure does not affect inventory correctness.
- Kafka failure does not lose committed booking events.
- Worker restarts do not release inventory twice.
- Payment gateway failures do not create unverified bookings.
- Database failover does not proceed without considering transaction durability.

**Key principle:** Every critical operation must be recoverable, idempotent, and safe to retry.


## 15. Monitoring, Logging, Metrics, and Alerting

Monitoring and observability help identify performance bottlenecks, detect failures, and maintain system reliability during high-traffic flash sales.

The system should track API performance, database health, inventory consistency, payment processing, and background worker activity.

### 15.1 Monitoring Architecture

Example monitoring stack:

- Prometheus: Collects application and infrastructure metrics.
- Grafana: Visualizes metrics through dashboards.
- Centralized logging: Collects and searches application logs.
- Alerting system: Sends notifications when important thresholds are exceeded.

Example architecture:

```text
       Node.js API Instances
                 |
                 v
         Metrics Endpoint
                 |
                 v
             Prometheus
                 |
                 v
              Grafana
                 |
                 v
              Alerts


       Application Logs
                 |
                 v
        Centralized Logging
```

### 15.2 API Metrics

Track the following API metrics:

| Metric | Description |
|---|---|
| Request count | Total incoming API requests. |
| Requests per second | Incoming request rate. |
| Response time | API processing latency. |
| p50 latency | Median response time. |
| p95 latency | Response time below which 95% of requests complete. |
| p99 latency | Response time below which 99% of requests complete. |
| Error rate | Percentage of failed requests. |
| HTTP 429 count | Rate-limited requests. |
| HTTP 503 count | Temporarily unavailable responses. |

These metrics help identify API bottlenecks and overload conditions.

### 15.3 Inventory Metrics

Inventory consistency is the most important business metric.

Track:

- Total ticket capacity.
- Available tickets.
- Successful reservations.
- Expired reservations.
- Cancelled reservations.
- Confirmed bookings.
- Empty inventory buckets.
- Failed reservation attempts.
- Inventory update errors.

Important consistency checks:

```text
Total inventory =
Available inventory +
Active reserved inventory +
Confirmed inventory
```

This equation assumes each ticket belongs to exactly one of these states and that cancelled or expired reservations have already returned their tickets to available inventory.

The system should continuously validate that inventory counts remain within their configured limits.

Any negative inventory value or unexplained inventory mismatch should trigger an alert.

### 15.4 Database Metrics

Monitor MySQL for:

- Active connections.
- Connection-pool utilization.
- Query execution time.
- Transaction latency.
- Row lock waits.
- Deadlocks.
- Slow queries.
- CPU and memory utilization.
- Replication lag, if replicas are used.
- Database availability.

These metrics help identify whether inventory contention or database capacity is limiting throughput.

### 15.5 Redis Metrics

Monitor:

- Redis availability.
- Command latency.
- Memory usage.
- Cache hit ratio.
- Cache miss ratio.
- Connected clients.
- Evictions.
- Rate-limit rejections.
- Connection errors.

Redis performance should be monitored independently because cache failures can increase database traffic.

### 15.6 Kafka and Worker Metrics

Monitor Kafka:

- Message production rate.
- Message consumption rate.
- Consumer lag.
- Broker availability.
- Failed message delivery.
- Retry counts.

Monitor background workers:

- Pending outbox event count.
- Age of the oldest unpublished event.
- Expired reservations waiting for processing.
- Expiry worker processing rate.
- Worker failures.
- Payment webhook processing failures.
- Notification delivery failures.

A growing backlog can indicate that consumers or publishers cannot keep up with incoming events.

### 15.7 Payment Metrics

Payment processing should have separate monitoring.

Track:

- Payment order creation attempts.
- Successful payments.
- Failed payments.
- Pending payments.
- Webhook delivery failures.
- Duplicate webhook events.
- Late successful payments.
- Refund attempts and failures.
- Time between payment success and booking confirmation.

Payment and booking mismatches should trigger alerts and reconciliation.

### 15.8 Alerting Strategy

Example alerts:

| Condition | Alert |
|---|---|
| MySQL unavailable | Critical |
| Inventory becomes negative | Critical |
| Booking and inventory mismatch | Critical |
| API error rate increases significantly | Warning/Critical |
| Reservation p95 latency exceeds target | Warning |
| Database connection pool near capacity | Warning |
| Kafka consumer lag increases continuously | Warning |
| Oldest outbox event exceeds threshold | Warning |
| Expired reservation backlog grows | Warning |
| Payment webhook failures increase | Warning |

Thresholds should be selected based on load-test results and operational requirements.

### 15.9 Distributed Request Tracing

A single user request may pass through multiple components:

```text
User Request
     |
     v
Load Balancer
     |
     v
Node.js API
     |
     v
Redis / MySQL
     |
     v
Payment Gateway
     |
     v
Kafka
     |
     v
Background Worker
```

Use a correlation ID or distributed trace ID to connect related operations.

This makes it easier to investigate slow requests and failures across services.

For example, a reservation ID can help trace:

- Reservation API request.
- Inventory transaction.
- Payment order creation.
- Payment webhook.
- Booking confirmation.
- Kafka event publication.
- Notification processing.

Use OpenTelemetry as an example framework for distributed tracing.

### 15.10 Logging Strategy

Application logs should capture important business and technical events.

Example:

```json
{
  "level": "info",
  "event": "RESERVATION_CREATED",
  "reservationId": 501,
  "eventId": 101,
  "userId": 5001,
  "correlationId": "req-abc-123",
  "timestamp": "2026-12-10T10:30:00Z"
}
```

Logs should help investigate failures without exposing sensitive information.

Never log:

- Passwords.
- Authentication tokens.
- Payment credentials.
- Full payment card information.
- Webhook secrets.
- Sensitive personal information.

### 15.11 Flash-Sale Dashboard

During the sale, the operations team should have a dashboard showing:

- Incoming requests per second.
- Successful reservations per second.
- Remaining ticket inventory.
- Reservation failure rate.
- API p95 and p99 latency.
- MySQL transaction latency.
- Database connection utilization.
- Redis latency.
- Kafka consumer lag.
- Pending outbox events.
- Payment success and failure rates.

This provides a real-time view of system health.

### 15.12 Important Design Guarantees

- API performance can be monitored during peak traffic.
- Database contention can be detected.
- Inventory inconsistencies trigger critical alerts.
- Payment processing failures can be investigated.
- Kafka and worker backlogs are visible.
- Distributed tracing helps identify slow components.
- Logs support troubleshooting without exposing sensitive data.

**Key principle:** Observability allows us to detect problems early, understand their root causes, and recover before they affect a large number of users.


## 16. Final System Architecture

The following diagram represents the complete flash-sale inventory system and the interactions between its major components.

### 16.1 Complete Architecture Diagram

```mermaid
flowchart TD
    U[Users] --> LB[Load Balancer]
    LB --> API[Node.js / Express API Instances]

    API --> AUTH[Authentication and Authorization]
    AUTH --> RL[Rate Limiting]
    RL --> REDIS[(Redis Cache)]

    API --> RES[Reservation Service]
    RES --> INV[Inventory Bucket Selection]
    INV --> DB[(MySQL Primary)]

    DB --> RSV[Reservations]
    DB --> BK[Bookings]
    DB --> PAY[Payments]
    DB --> OUT[Transactional Outbox]
    DB --> IB[Inventory Buckets]

    API --> PG[Payment Gateway]

    PG --> WH[Payment Webhook]
    WH --> API

    OUT --> PUB[Outbox Publisher]
    PUB --> K[Kafka]

    K --> NC[Notification Consumer]
    K --> TC[Ticket Generation Consumer]
    K --> AC[Analytics Consumer]

    WORKER[Reservation Expiry Worker] --> DB

    API --> MON[Monitoring and Logging]
    WORKER --> MON
    PUB --> MON
    K --> MON
    DB --> MON
    REDIS --> MON

    MON --> G[Prometheus and Grafana]
```

### 16.2 Complete Purchase Flow

1. User accesses the event through the frontend.
2. Load balancer distributes the request to a Node.js API instance.
3. Backend authenticates the user and applies rate limiting.
4. Event information is retrieved from Redis when available.
5. User submits a reservation request with an idempotency key.
6. Reservation service selects an inventory bucket.
7. MySQL atomically decrements inventory and creates a reservation in one transaction.
8. Backend creates a payment order through the payment gateway.
9. User completes payment.
10. Payment gateway sends a webhook to the backend.
11. Backend verifies payment and reservation validity.
12. MySQL transaction confirms the reservation, records payment success, creates the booking, and inserts an outbox event.
13. Outbox publisher sends the event to Kafka.
14. Kafka consumers process notifications, ticket generation, and analytics asynchronously.
15. Expiry workers release inventory from reservations that were not paid before expiration.

### 16.3 Core Design Principles

- MySQL is the authoritative source of truth for inventory and bookings.
- Atomic conditional updates prevent inventory from becoming negative.
- Inventory bucketing reduces contention on a single inventory row.
- Database transactions keep inventory and reservation changes consistent.
- Idempotency prevents duplicate reservations.
- Payment verification happens on the backend.
- Transactional outbox prevents committed booking events from being lost.
- Kafka handles asynchronous processing.
- Redis reduces unnecessary database reads and supports rate limiting.
- Background workers handle reservation expiry and recovery.
- Monitoring and alerting help identify failures during peak traffic.

### 16.4 Expected Outcome

The proposed architecture is designed to allocate a maximum of 10,000 tickets without overselling while handling high-concurrency reservation attempts.

The target of processing the flash sale within 3 seconds must be validated through realistic load testing and infrastructure capacity planning.

The architecture prioritizes inventory consistency, payment correctness, fault tolerance, and horizontal scalability.
```
