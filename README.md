
# Flash-Sale Inventory System

## High-Concurrency Ticket Booking System

A system design for handling flash-sale ticket purchases under extremely high traffic while guaranteeing inventory correctness and preventing overselling.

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

