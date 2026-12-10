# ADR 0006: Always-on Cloud Run workers (no CPU throttling, min = max = 1) for producer and processor; scale to zero for the dashboard

- **Status:** Accepted
- **Date:** December 2026
- **Deciders:** Chandana, Dinesh

## Context

All three services run as Docker containers on Cloud Run, but they behave very differently:

- The **producer** holds one long-lived SSE connection to Wikimedia and publishes continuously.
- The **processor** holds a StreamingPull connection to Pub/Sub and writes continuously.
- The **dashboard** is a normal web app that only works when someone opens it.

Cloud Run's default is **request-based billing**: CPU is only allocated while an HTTP request
is being handled, and instances scale to zero when idle [1]. A background loop that runs outside
requests would be throttled to almost no CPU and could be shut down at any time. Cloud Run's
**instance-based billing** ("CPU always allocated", `--no-cpu-throttling`) keeps the CPU on for
the whole lifetime of the instance [1].

A second concern is duplicates: two producer instances would both read the same stream and
publish every edit twice.

## Decision

`infra/deploy.sh` deploys:

| Service | Settings | Reason |
|---|---|---|
| producer | `--no-cpu-throttling --min-instances 1 --max-instances 1`, 1 vCPU, 512 MiB, not public | The SSE loop must run all the time; normally one reader avoids double publishing (Cloud Run can briefly exceed the limit, e.g. during a redeploy; dedup on `event_id` removes those duplicates). |
| processor | same as producer | The StreamingPull loop must run all the time; one instance easily handles 15 msg/s. |
| dashboard | `--cpu-throttling --min-instances 0 --max-instances 2`, 1 vCPU, 1 GiB, session affinity, 3600 s timeout, public | Request-driven; costs nothing when nobody looks. |

Both workers expose a small `/health` endpoint because a Cloud Run service must listen on a port,
and both handle `SIGTERM` to flush and stop cleanly when Cloud Run replaces an instance.

## Consequences

Positive:
- The pipeline keeps running 24/7 with no external trigger, and data is always fresh.
- One producer means almost no duplicate publishing from the source side (a brief overlap during a redeploy is possible and handled by dedup).
- **Dashboard scale to zero saves about $63 per month** compared with an always-on 1 vCPU / 1 GiB
  instance at Frankfurt list price, about 99% of its cost [2].

Negative / trade-offs:
- **Fixed cost.** Each always-on 1 vCPU / 0.5 GiB instance costs about
  2,628,000 s x ($0.0000216 per vCPU-s + 0.5 x $0.0000024 per GiB-s) = **about $60 per month** at
  Frankfurt list price [2]. The two workers are about 85% of the whole bill at today's volume, and
  the CPU is mostly idle at 15 msg/s. The cost profile is "fixed compute, linear data". This is why
  `infra/teardown.sh` exists: remove the services whenever live data is not needed.
- **No automatic scaling.** `max-instances 1` caps throughput. The processor is stateless and could
  scale out, but the producer cannot without partitioning the stream.
- **Single point of failure** for a short time. A dropped SSE connection is resumed with
  `Last-Event-ID`, so no events are skipped, only delayed. But the last event id is held only in
  memory: if the producer *container* restarts, it reconnects at the live position and edits
  during the gap can be missed (report §10.1). Pub/Sub buffers processor restarts.
- Running a background worker as a Cloud Run *service* is a workaround (fake HTTP port). Cloud Run
  **worker pools** are now the intended product for continuous pull work and would remove the
  health endpoint [3].
- The dashboard has a cold start of a few seconds for the first visitor.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| **Scale to zero for producer and processor** (request-based) | The loops would be throttled or stopped between requests; the SSE stream would be lost and messages would pile up. Does not work for long-lived connections. |
| **Pub/Sub push to a request-based processor** | Possible for the processor (not the producer). At a constant 15 msg/s it would rarely be idle, so the saving is unclear and batching is harder. Worth measuring. |
| **Compute Engine VM (e2-micro / e2-small) with Docker** | Could be cheaper, but we would manage the OS, restarts, logging and deployment ourselves. Cloud Run gives managed restarts, logs and revisions. |
| **Cloud Run jobs on a schedule** (e.g. every minute) | Freshness of minutes, a gap between runs in the SSE stream (resumable, but bursty), and more moving parts (Cloud Scheduler). |
| **Cloud Run worker pools** | The cleaner future home for both workers, with optional backlog-based autoscaling for the processor (CREMA) [3], [4]. Not used yet to keep one deploy path for all three services. |

## References

1. Google Cloud, "Billing settings for services" (Cloud Run). https://docs.cloud.google.com/run/docs/configuring/billing-settings
2. Google Cloud, "Cloud Run pricing." https://cloud.google.com/run/pricing
3. Google Cloud, "Deploy worker pools." https://docs.cloud.google.com/run/docs/deploy-worker-pools
4. Google Cloud, "Autoscale worker pools based on Pub/Sub queue volume." https://docs.cloud.google.com/run/docs/tutorials/autoscale-workerpools-pubsub
