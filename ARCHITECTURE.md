# Tomato Live architecture

One long-running Go process serves the REST API, hosts the optional static demo, runs dispatch workers, and streams tracking. Neon Postgres with PostGIS holds durable state.

```mermaid
flowchart LR
    C[Clients] --> API[Go API]
    P[Mock payment provider] -->|Signed webhook| API
    API -->|State and dispatch jobs| DB[(Neon / PostGIS)]
    DB <-->|Jobs and offers| W[Dispatch worker]
    DB --> SSE[SSE tracking]
    SSE -->|Status, position, ETA| C
    API -->|Support intent| AI[OpenRouter]

    classDef external fill:#fff1d6,stroke:#a96112,color:#402209;
    classDef service fill:#dcecff,stroke:#3166a3,color:#152e50;
    classDef storage fill:#dcf4e8,stroke:#27805d,color:#133c2b;
    class C,P,AI external;
    class API,W,SSE service;
    class DB storage;
```

`dispatch_jobs` lives in the same database as the orders. The API does not pick or offer a rider in the `READY` request.

## Data model

| Relation | Important fields and constraints |
| --- | --- |
| `actors` | `id`, JWT role, restaurant pickup point, optional demo session. |
| `riders` | One row per rider actor. `active` and `reserved` are nonnegative and their sum cannot exceed `capacity`. |
| `locations` | One latest point and `seen_at` per rider. A GiST index supports radial searches on `geography(Point,4326)`. |
| `orders` | Customer, restaurant, optional assigned rider, state, payment flag, destination, total, revision and dispatch round. Unique `(customer_id, idem_key)` with a request fingerprint. |
| `order_events` | Durable order status and rider changes keyed by `(order_id, revision)` for SSE replay. |
| `offers` | Order, rider, round, state and expiry; a partial unique index permits only one open offer per order. |
| `dispatch_jobs` | One job row per order, with due time and an expiring worker lease. |
| `payment_events` | Unique provider event ID and one successful payment per order. Cancelled orders can be marked for refund reconciliation. |
| `rate_buckets`, `stream_leases` | Shared rate and concurrent stream limits. |

## Walkthrough

**How do you prevent double assignment?** The worker locks the order and reserves a slot on the nearest unlocked, eligible rider; the offer and reservation commit together. Acceptance locks the order and rider, then rechecks the offer, assignment and rider presence. Turning a reservation into an active assignment is atomic. The unique open-offer index, the single `orders.rider_id`, and the rider capacity constraint protect against concurrent workers and requests. Cancellation and delivery release capacity in their state-transition transaction.

**What if a rider accepts after 30 seconds?** The accept path checks the database clock after obtaining locks, and the offer update checks the expiry again. An unaccepted offer at or past its deadline returns `409`, even if its expiry worker has not yet run. The worker releases the reservation and retries with the next eligible rider. A retry of a previously successful accept returns the existing assignment without consuming another slot. Worker leases let another worker reclaim an abandoned job.

**How do location writes scale?** Each ping upserts one point with its server receipt time; the application does not append location history or rewrite orders for pings. Candidate search uses the spatial index and a 60-second freshness cutoff. At the evaluation rate, 100 riders sending every five seconds produce about 20 location writes per second. That is the measured workload profile, not a proof of production capacity at every traffic burst.

## Trade-offs

- **Postgres for both state and queue:** `READY` and its dispatch job commit atomically without a message broker. Queue polling has a database cost, and dispatch latency depends on database round trips. Run the service near Neon and benchmark before separating the queue.
- **SSE over WebSockets:** Tracking is server-to-client. Clients authenticate, receive a snapshot, and can replay order revisions with `Last-Event-ID`. Each open stream samples the database; very large concurrent fan-out would warrant shared sampling or a separate event distribution layer.
- **Estimated route and batching:** ETA uses PostGIS distance with a road multiplier and pickup allowance; batches respect detour bounds. This is not live traffic routing. An ETA is unavailable when the rider location is stale.
- **Model scopes:** The model selects the `get_order_context` tool and intent. The backend checks ownership before the model call and renders facts from authoritative data; text from the model cannot supply a new status or ETA. Provider failure falls back to local intent selection.
