# Tomato Live

Go backend for paid food orders, queue-driven rider dispatch, and live customer tracking. Postgres is the source of truth; PostGIS finds nearby riders. The API, workers, and SSE gateway run in one process. OpenAPI and interactive docs are at `/docs`. See [ARCHITECTURE.md](ARCHITECTURE.md) for the diagram, data model, and dispatch walkthrough.

## Run with Neon

1. Create a Neon database in a region close to the service. In **Connect**, copy the **pooled** URL for normal requests and **direct** URL for migrations. Keep the generated SSL parameters.
2. With Go 1.24 or later installed, run `Copy-Item .env.example .env` in PowerShell (or `cp .env.example .env` in bash). Edit `.env`:

    ```dotenv
    DATABASE_URL=<pooled Neon URL>
    DATABASE_URL_DIRECT=<direct Neon URL>
    JWT_SECRET=<random secret, at least 32 bytes>
    PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test
    EVAL_ENABLED=true
    PORT=8080
    ```

    To generate a JWT secret in PowerShell:

    ```powershell
    $key = New-Object byte[] 32
    $rng = [Security.Cryptography.RandomNumberGenerator]::Create()
    $rng.GetBytes($key)
    [Convert]::ToBase64String($key)
    $rng.Dispose()
    ```

    The example webhook secret and unauthenticated eval provisioning are for the evaluation environment. Use a separate database, disable the eval hook, and choose a private webhook secret for other deployments. Never commit `.env`.

3. Run `go run . migrate` once. The migration enables PostGIS and creates versioned tables and functions. Then run `go run .`. Check `http://localhost:8080/healthz` and `http://localhost:8080/docs`.
4. Set `OPENROUTER_API_KEY` to enable model function calls for support via OpenRouter. `OPENROUTER_MODEL` defaults to `openai/gpt-4.1-mini`; choose a model that supports tools if you override it. Without a model key, the same caller-scoped tools and response formatter run with local intent selection.

For a host with a Go toolchain, build with `go build -o tomato .`, run `./tomato migrate` as the release command using the direct URL, and keep `./tomato` running with the pooled URL. Set env vars as host secrets. Allow SSE streaming without proxy buffering and use `/healthz` for readiness. A scale-to-zero web host may stop dispatch while the service is idle.

## Test logins

There are no shared passwords or checked-in tokens. On an evaluation deployment, `EVAL_ENABLED=true` enables the fixture endpoint. From PowerShell:

```powershell
$api = 'http://localhost:8080' # or the deployment's HTTPS base URL
$body = '{"riders":1,"restaurants":1,"customers":1,"near":{"lat":12.97,"lng":77.59},"rider_capacity":2}'
$actors = Invoke-RestMethod -Method Post -Uri "$api/api/eval/actors" -ContentType 'application/json' -Body $body
$customer = $actors.customers[0]
$restaurant = $actors.restaurants[0]
$rider = $actors.riders[0]
```

Each actor has an `id` and a 24-hour `token`; riders also have `capacity`. Use `Authorization: Bearer <token>` for the matching role. To provision an admin, run `go run . actor admin` in the service environment and use the returned token. The public fixture endpoint does not mint admins.

## API walkthrough

- Get fixture IDs and JWTs from `POST /api/eval/actors` when `EVAL_ENABLED=true`. For normal provisioning, use `go run . actor customer`, `go run . actor admin`, `go run . actor restaurant 12.97 77.59` or `go run . actor rider 12.97 77.59`. The command outputs an ID and 24-hour JWT; the rider also receives a capacity. Send `Authorization: Bearer <token>` for role-protected calls.
- Create an order with a customer JWT, `Idempotency-Key`, and `{"restaurant_id":"<uuid>","destination":{"lat":12.975,"lng":77.595},"items":[{"sku":"pizza","quantity":1}]}`. The mock catalog is pizza (899), burger (599), salad (499), and fries (299), priced in integer minor units. `GET /api/orders/{id}` returns the order including `id`, `status` and `total`. An equivalent create retry returns `200` with the same ID; conflicting key reuse returns `409`.
- Send `{"id":"evt_123","type":"payment.succeeded","data":{"order_id":"<uuid>","amount":899}}` to `POST /api/payments/webhook`. Use `X-Signature: t=<unix seconds>,v1=<hex signature>` with HMAC-SHA256 over `<t>.<raw body>`, using the configured webhook secret. The amount is the order's `total` in minor units. Signatures more than five minutes from the service clock are rejected. A repeated event or a second payment for the same order returns `409` without changing state.
- The owning restaurant sets `ACCEPTED` once paid, then `READY`. Riders send positions every five seconds, poll `GET /api/riders/{id}/offers`, and accept an offer within 30 seconds. A successful assignment leaves the public status `READY` until the rider sets `PICKED_UP`, then `DELIVERED`. A customer can cancel while `PLACED`; the owning restaurant or admin can cancel before pickup. A payment recorded for a canceled order is flagged for mock refund reconciliation.
- Stream with `curl -N -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/orders/$ID/track` in bash (use `curl.exe` in PowerShell). The stream sends `snapshot`, revisioned `status`, updated `tracking`, and `heartbeat` events. Reconnect with `Last-Event-ID` to replay missed status events, followed by a fresh snapshot. For browser clients, use streaming `fetch` so you can send the bearer header. ETA uses distance with a road multiplier and a pickup allowance; it is suppressed when an assigned rider hasn't pinged in 60 seconds.
- Call `POST /api/support/ask` with `{"question":"why is it late?","order_id":"<uuid>"}` using the customer token. Omitting `order_id` selects that customer's latest order. Admins can use `GET /api/ops/orders/{id}/delay`. Order facts are loaded from the database and rendered by the service; model output selects intent and cannot override status or ETA.

## Dispatch and load

`READY` commits a due job. Workers lease jobs with `SKIP LOCKED`, reserve a slot on the nearest fresh eligible rider, and schedule the same job for offer expiration. An order row lock serializes assignment, cancellation, and expiry; rider row locks and the `active + reserved <= capacity` database constraint protect capacity across orders. Acceptance checks the DB clock again under lock, and converting a reservation to an assignment is atomic. A timed-out offer releases its reservation and the job tries the next rider. Jobs are safe to reclaim after a worker crash.

Location writes upsert one indexed position per rider without rewriting the order. SSE uses durable order revisions and samples the newest rider position. At evaluation scale, 100 riders pinging every five seconds produce 20 location updates per second.

Shared Postgres rate limits cover order creation, location ingestion, eval provisioning, support, and tracking. `SURGE_ENABLED=true` expands the configured radius by up to 2× for areas with high ready-order demand relative to free rider slots. `BATCHING_ENABLED=true` allows a second assignment only when a route merging the two orders fits both detour bounds. It checks candidate routes before offering and on acceptance; tracking estimates reflect a feasible merged path. Both options default to off.

## Test and simulate

```powershell
go test ./...
go vet ./...
# Use the direct URL of a test database or branch:
$env:TEST_DATABASE_URL = '<direct Postgres URL>'
go test -v ./...

# Optional live model and both simulator profiles (temporary DB schemas):
$env:TEST_OPENROUTER = 'true'
$env:TEST_SIMULATOR = 'true'
go test -v -timeout 10m ./...

# With eval provisioning enabled on the running API:
go run ./cmd/simulator
go run ./cmd/simulator -evaluation
```

The simulator defaults to 200 orders over 80 seconds and 100 moving riders. Evaluation mode submits 300 orders over two minutes. Use `-window 30s` for a higher submission rate. Some riders let offers expire intentionally. It reports backlog, duplicate assignments, maximum rider load, p95 offer and acceptance latency, and received SSE events. The simulator uses `PAYMENT_WEBHOOK_SECRET` from `.env` or the environment; use the same secret as the instance under test.

Integration tests create and drop their own schemas. The test database role must be able to create schemas and use PostGIS.

## Interactive demo and GitHub Pages

Set `DEMO_ENABLED=true` on a demo deployment and run `go run . migrate` before starting it. Locally, open `http://localhost:8080/demo/`; the API address fills in automatically. The page provisions sandbox actors, creates and mock-pays an order, and then lets you mark it ready, accept the offer, simulate rider movement, and watch authenticated tracking and support.

To serve the static version, set GitHub Pages to deploy from branch `main` and folder `/docs`. Host the Go service separately on an HTTPS host with a continuously running worker. Set `DEMO_ORIGIN=https://<owner>.github.io` on that service (the origin has no project path). Paste the Go service’s HTTPS address into the page or link to the page with `?api=https%3A%2F%2Fyour-api.example`. Keep Neon, OpenRouter, and webhook credentials on the Go host.

Demo sessions are opt-in, rate-limited, and isolated from regular riders and orders. The mock payment route requires a sandbox customer token for its own order. Use a separate Neon branch for public demos if you want to keep fixture records out of your main database.

## Feature status

| Requirement                                                             | Status                                                                                                                                                   |
| ----------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| M1 – M2: JWT roles, validation, order transitions and idempotency       | Implemented; lifecycle and role tests                                                                                                                    |
| M3 – M4: PostGIS locations, nearest-rider dispatch, expiry and capacity | Implemented; offline, next-offer and race tests                                                                                                          |
| M5: Live tracking and ETA                                               | Implemented; authenticated SSE, reconnect and stale ETA tests                                                                                            |
| M6: Payments                                                            | Implemented; signature, payment gate and replay tests                                                                                                    |
| M7: AI support and ops delay classification                             | Implemented; `get_order_context` tool, live OpenRouter test and local fallback                                                                           |
| G1 – G2: Integration races and simulator                                | Implemented; 200- and 300-order profiles passed against Neon with no double assignments                                                                  |
| Bonus: batching, surge, rate limiting                                   | Implemented and tested locally against Neon. Enable batching and surge with `BATCHING_ENABLED=true` and `SURGE_ENABLED=true`; rate limits are always on. |

The load profiles use a locally running Go service connected to Neon. Those results do not certify the public deployment. For submission, provide its HTTPS URL and check `/healthz`, `/docs` and `/demo/` from a private browser session, plus `POST /api/eval/actors` without a token. `/demo/` requires `DEMO_ENABLED=true`.

## AI usage log

| Tool                                                             | Use                                                                                                                                 | Verification                                                                                                                                                                     |
| ---------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| OpenCode coding assistant                                        | Planned and implemented the backend, static demo, tests and documentation; diagnosed migration, dispatch and test-isolation issues. | Go tests, Neon integration tests, simulator runs, `go vet`, and OpenAPI validation.                                                                                              |
| OpenRouter (`nvidia/nemotron-3.5-super-vl:free` in live testing) | Runtime support selects `get_order_context` and the `where` or `late` intent.                                                       | Provider tool call tested live. The server verifies ownership, reads order facts from Postgres, and renders status and ETA itself. Provider failure uses local intent selection. |
