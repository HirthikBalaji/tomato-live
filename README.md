# Tomato Live

Order dispatch and live tracking backend for a city-scale food delivery app (designed for ~50,000 orders/day).

## Stack
- **Runtime**: Node.js 20, TypeScript, Fastify
- **Database**: PostgreSQL 16 (source of truth, plain SQL migrations in `migrations/`)
- **Cache / Queue / PubSub**: Redis (GEO, last-seen ZSET, BullMQ dispatch & expiry workers, pub/sub for SSE)
- **Validation & Docs**: Zod, OpenAPI / Swagger UI at `/docs`
- **Testing**: Vitest (integration tests against real PostgreSQL and Redis)

---

## Setup

### Local (with Docker Compose)
```bash
cp .env.example .env
docker compose up --build
```
The API will be available at `http://localhost:3000` and OpenAPI UI at `http://localhost:3000/docs`.

### Local (without Docker)
Ensure PostgreSQL 16 and Redis are running, then:
```bash
cp .env.example .env
npm ci
npm run migrate
npm run dev
```

### Run Tests & Simulator
```bash
npm test                                    # Vitest integration suite against real Postgres & Redis
npm run simulate                            # 100 moving riders (5s pings) & 300 orders in 2 minutes via public API
npx tsx scripts/smoke.ts http://localhost:3000   # End-to-end smoke test (order lifecycle, SSE, forged/replayed webhooks)
LLM_API_KEY=nvapi-... npx tsx scripts/live-llm-check.ts  # Live NVIDIA NIM tool-calling support verification
```

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `PORT` | `3000` | HTTP server listen port |
| `HOST` | `0.0.0.0` | HTTP server bind host |
| `NODE_ENV` | `development` | `development`, `test`, or `production` |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/tomato_live` | PostgreSQL connection string |
| `REDIS_URL` | `redis://localhost:6379` | Redis connection URL |
| `JWT_SECRET` | `dev_jwt_secret_change_in_prod` | HMAC secret for signing/verifying JWTs |
| `PAYMENT_WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 secret for `X-Signature` verification |
| `ENABLE_EVAL_HOOKS` | `false` | Enables `POST /api/eval/actors` when `"true"` |
| `LLM_API_KEY` | `""` | NVIDIA NIM / OpenAI-compatible API key for `POST /api/support/ask` (also reads `NVIDIA_API_KEY`; falls back to template if unset) |
| `LLM_MODEL` | `nvidia/nemotron-3.5-super-vl-120b-a12b` | Chat completions model for support tool calling |
| `LLM_BASE_URL` | `https://integrate.api.nvidia.com/v1` | Base URL for NVIDIA NIM / OpenAI-compatible LLM API |
| `ADMIN_EMAIL` | `""` | If set with `ADMIN_PASSWORD`, seeds/updates an `admin` user at startup |
| `ADMIN_PASSWORD` | `""` | Password for the seeded `admin` user (log in via `POST /api/auth/login`) |
| `DISPATCH_RADIUS_METERS` | `5000` | Normal rider search radius around restaurant |
| `DISPATCH_SURGE_RADIUS_METERS` | `10000` | Widened radius when waiting orders outnumber free riders |
| `OFFER_TTL_SECONDS` | `30` | Seconds before an unaccepted offer expires |
| `EXCLUSION_COOLDOWN_SECONDS` | `60` | Cooldown before re-offering to a rider after expiry |
| `RIDER_OFFLINE_SECONDS` | `60` | Silence window before a rider is considered offline |
| `DEFAULT_RIDER_SPEED_KMH` | `20` | Default speed for ETA estimation before smoothed ping speed |
| `RATE_LIMIT_MAX_PER_MIN` | `3000` | Per-actor rate limit per minute |

---

## Assumptions & Contract Choices
- **Money units**: Integer minor units (e.g., paise/cents). `POST /api/orders` computes `total = sum(quantity * unit_price)` strictly on the server.
- **Order creation payload**:
  ```json
  {
    "restaurant_id": "<uuid>",
    "items": [{ "name": "Biryani", "quantity": 2, "unit_price": 25000 }],
    "delivery_location": { "lat": 12.978, "lng": 77.602 },
    "prep_seconds": 300
  }
  ```
- **Error envelope**: Every error (400 validation, 401, 403, 404, 409, 429, 500) returns `{"error":{"code","message","details"}}`.
- **Admin delayed orders endpoint**: `GET /api/admin/delayed-orders` (optional `?reason=...` filter, requires `admin` role).
- **Eval actors**: Restaurants are scattered within ~600m of `near`; riders start offline (not in Redis GEO/last-seen) until their first location ping.

---

## Curl Walkthrough

### 1. Seed Test Actors (`ENABLE_EVAL_HOOKS=true`)
```bash
ACTORS=$(curl -s -X POST http://localhost:3000/api/eval/actors \
  -H 'Content-Type: application/json' \
  -d '{"riders":2,"restaurants":1,"customers":1,"near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}')
echo "$ACTORS"
```
Extract `CUSTOMER_TOKEN`, `RESTAURANT_ID`, `RESTAURANT_TOKEN`, `RIDER_ID`, `RIDER_TOKEN` from the response.

### 2. Rider Comes Online (Location Ping)
```bash
curl -s -X POST http://localhost:3000/api/riders/$RIDER_ID/location \
  -H "Authorization: Bearer $RIDER_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"lat":12.9716,"lng":77.5946}'
```

### 3. Customer Places an Order (Idempotent)
```bash
ORDER=$(curl -s -X POST http://localhost:3000/api/orders \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H 'Idempotency-Key: order-walkthrough-1' \
  -H 'Content-Type: application/json' \
  -d "{\"restaurant_id\":\"$RESTAURANT_ID\",\"items\":[{\"name\":\"Masala Dosa\",\"quantity\":2,\"unit_price\":15000}],\"delivery_location\":{\"lat\":12.978,\"lng\":77.602}}")
echo "$ORDER"
```

### 4. Payment Webhook (`X-Signature` HMAC-SHA256)
```bash
TS=$(date +%s)
BODY="{\"id\":\"evt_1\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"$ORDER_ID\",\"amount\":30000}}"
SIG=$(printf "%s.%s" "$TS" "$BODY" | openssl dgst -sha256 -hmac "whsec_aiopen_r2_test" | awk '{print $2}')

curl -s -X POST http://localhost:3000/api/payments/webhook \
  -H 'Content-Type: application/json' \
  -H "X-Signature: t=$TS,v1=$SIG" \
  -d "$BODY"
```

### 5. Restaurant Accepts and Marks Ready
```bash
curl -s -X POST http://localhost:3000/api/orders/$ORDER_ID/status \
  -H "Authorization: Bearer $RESTAURANT_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"status":"ACCEPTED"}'

curl -s -X POST http://localhost:3000/api/orders/$ORDER_ID/status \
  -H "Authorization: Bearer $RESTAURANT_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"status":"READY"}'
```

### 6. Rider Polls Offers and Accepts
```bash
curl -s http://localhost:3000/api/riders/$RIDER_ID/offers \
  -H "Authorization: Bearer $RIDER_TOKEN"

curl -s -X POST http://localhost:3000/api/riders/$RIDER_ID/offers/$OFFER_ID/accept \
  -H "Authorization: Bearer $RIDER_TOKEN"
```

### 7. Track Live Order via SSE
```bash
curl -N "http://localhost:3000/api/orders/$ORDER_ID/track?token=$CUSTOMER_TOKEN"
```

### 8. Rider Picks Up and Delivers
```bash
curl -s -X POST http://localhost:3000/api/orders/$ORDER_ID/status \
  -H "Authorization: Bearer $RIDER_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"status":"PICKED_UP"}'

curl -s -X POST http://localhost:3000/api/orders/$ORDER_ID/status \
  -H "Authorization: Bearer $RIDER_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"status":"DELIVERED"}'
```

### 9. AI Support & Admin Delayed Orders
```bash
curl -s -X POST http://localhost:3000/api/support/ask \
  -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"order_id\":\"$ORDER_ID\",\"question\":\"Where is my order?\"}"

# Log in as the seeded admin (requires ADMIN_EMAIL and ADMIN_PASSWORD)
ADMIN_TOKEN=$(curl -s -X POST http://localhost:3000/api/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"email":"admin@tomatolive.local","password":"change_me_admin_password"}' | node -e "const d=JSON.parse(require('fs').readFileSync(0,'utf8'));console.log(d.token)")

curl -s http://localhost:3000/api/admin/delayed-orders \
  -H "Authorization: Bearer $ADMIN_TOKEN"

# Live Ops Console (Leaflet + OpenStreetMap + SSE)
# Open http://localhost:3000/ops in a browser and log in with ADMIN_EMAIL / ADMIN_PASSWORD
curl -s http://localhost:3000/api/admin/metrics \
  -H "Authorization: Bearer $ADMIN_TOKEN"
curl -s http://localhost:3000/api/admin/orders/$ORDER_ID/dispatch-trace \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

---

## SSE Event Format

`GET /api/orders/:id/track` accepts JWT via `Authorization: Bearer <token>` or `?token=<token>`.

Events emitted:
- **`snapshot`** (sent immediately on connect):
  ```text
  event: snapshot
  data: {"type":"snapshot","order_id":"...","status":"READY","eta_seconds":420,"rider_id":"...","location":{"lat":12.9716,"lng":77.5946},"timestamp":"2026-12-26T13:00:00.000Z"}
  ```
- **`status`** (on every state transition or rider assignment):
  ```text
  event: status
  data: {"type":"status","order_id":"...","status":"PICKED_UP","eta_seconds":310,"rider_id":"...","location":{"lat":12.9720,"lng":77.5950},"timestamp":"..."}
  ```
- **`location`** (on each rider ping while order is active, with recomputed ETA):
  ```text
  event: location
  data: {"type":"location","order_id":"...","status":"PICKED_UP","eta_seconds":280,"rider_id":"...","location":{"lat":12.9740,"lng":77.5980},"timestamp":"..."}
  ```
- **`heartbeat`** (every 15 seconds):
  ```text
  event: heartbeat
  data: {"type":"heartbeat","order_id":"...","timestamp":"..."}
  ```

---

## Production Deployment (Always-On, BullMQ-Safe Redis)

Avoid hosts that sleep on idle (e.g., Render Free) and command-capped Redis free tiers (BullMQ workers issue continuous blocking/Lua commands).

Recommended: **Railway** (Hobby/Pro — never sleeps, managed PostgreSQL, unmetered Redis container):
1. Create a new Railway project from this GitHub repository (uses `Dockerfile` + `railway.toml`).
2. Add **PostgreSQL** and **Redis** services in the same Railway project.
3. Set environment variables on the API service:
   - `DATABASE_URL=${{Postgres.DATABASE_URL}}`
   - `REDIS_URL=${{Redis.REDIS_URL}}`
   - `JWT_SECRET=<strong-random-secret>`
   - `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`
   - `ENABLE_EVAL_HOOKS=true`
   - `NODE_ENV=production`
4. Deploy and verify `GET https://<your-domain>/health` and `GET https://<your-domain>/docs`.

