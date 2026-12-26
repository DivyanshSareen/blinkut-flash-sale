# AI ops demo: "Why did checkout errors spike?"

This is the M7 demo. An AI client (Claude Code) is connected to the `blinkut-ops`
MCP server and asked about a real incident on the live deployment. The server
has four read-only tools: `error_summary`, `query_metrics`, `search_logs` and
`trace_request`. They read Prometheus and Loki. They cannot change anything.

## How the incident was staged

On the VM, on 26 Dec 2026 (IST):

1. A demo store `demo-my4r180s` with product `flash-deal` was set up through `/api/eval/setup`.
2. 8 users reserved and checked out. All 8 checkouts returned 201.
3. The inventory container was stopped at **23:54:47 IST** (18:24:47Z).
4. While it was down, 30 users tried checkout and 30 tried reserve, about one every 2 s.
   - checkout: 30 × 503 `inventory_unavailable` (checkout can't hold stock without inventory, so it refuses)
   - reserve: 30 × 503 from Caddy (no inventory replica to send the request to)
5. Inventory was started again at **23:55:50 IST** (18:25:50Z).
6. 8 more users checked out. All 8 returned 201.

The AI was told none of this. It got only the question.

## What the tools return (checked by hand)

`error_summary` for 23:53–23:57 IST:

- checkout, `POST /api/checkout`, 503 `inventory_unavailable`: 30 in the window, 0 before it
- top warning and error logs: Caddy "no upstreams available" ×30, Caddy "dial tcp …:3000 connection refused" ×1, checkout "request failed" ×30

## Connecting a client

```
claude mcp add --transport http blinkut-ops https://34-126-211-8.sslip.io/mcp \
  --header "Authorization: Bearer <MCP_TOKEN>"
```

## The question

> Why did checkout errors spike at 23:55 IST on 26 Dec?

## The answer (unedited)

```
The checkout errors came from the inventory service being down for about a
minute. Nothing in checkout itself broke.

Timeline (26 Dec, IST)

| Time                | What happened                                              |
|---------------------|------------------------------------------------------------|
| 23:52:10            | Inventory starts (Server listening)                        |
| 23:54:42            | Last normal inventory log ("reservation confirmed")        |
| 23:54:47            | First checkout error: 503 inventory_unavailable            |
| 23:54:47 – 23:55:46 | 30 checkout 503s, one every ~2 s. Caddy also reports       |
|                     | lookup inventory ... no such host / no upstreams available |
| 23:55:50            | Inventory starts again                                     |
| 23:55:53            | Checkouts succeed again ("hold moved to paying",           |
|                     | "reservation confirmed")                                   |

In the 6 minutes before this window there were 0 errors. Prometheus agrees:
checkout 503s were above zero only from about 23:54:30 to 23:56:00 and were
zero after that.

Why it happened
- Checkout can't confirm a hold without inventory, so it returned 503
  inventory_unavailable. That's the right way to fail: no order went through
  without stock behind it.
- Inventory doesn't look like it crashed. It logged no error or warning before
  going quiet. Caddy's DNS lookup failed with "no such host", which happens
  when a container is stopped or recreated, not when the process inside it
  dies. Inventory also started twice in about 3.5 minutes (23:52:10 and
  23:55:50). That looks like a manual docker compose restart/up or a deploy,
  not a fault.
- Every request in that window came from the VM's own IP (34.126.211.8, user
  agent node) at a steady 2-second pace. That looks like one of your own test
  or load scripts running during the restart, not real users.

Two things worth fixing or preparing for the judges
1. While inventory was down, POST /api/cart/reserve got a bare 503 from Caddy,
   with no Retry-After header. The contract only names 409 and 429 for
   reserve. If a judge restarts a service mid-test, they'll see this. Possible
   fixes: a Caddy handle_errors that returns 503 with Retry-After, or
   lb_try_duration so Caddy waits a few seconds for the upstream to come back.
2. Inventory took about 3.5 s from container start to listening (23:55:46.5 to
   23:55:50). Every deploy will produce a burst of 503s like this one unless
   Compose has healthchecks and you restart services in a rolling way.

I can't see what stopped inventory, because the stop command isn't in any
service's logs. docker events or your shell history on the VM for around
23:54:45 would confirm it.
```

The client's closing offer to edit the Caddyfile is left out.

## Checking the answer against what really happened

- **Right:** the cause (inventory stopped, not crashed), the stop time (23:54:47), the restart time (23:55:50), the 30 checkout 503s, 0 errors before, the recovery, and that the traffic was a script on the VM.
- **It read the 23:52:10 start as a possible second restart.** That start came before the demo began and isn't part of it.
- **It found a real gap:** reserve returned Caddy's bare error with no `Retry-After` while no inventory replica was up. This is now fixed: Caddy waits up to 10 s for a replica, then answers 503 `{"error":"service_unavailable"}` with `Retry-After: 2` (tests C12 and C13).
