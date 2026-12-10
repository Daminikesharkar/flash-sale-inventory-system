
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
