# About live task events (experimental)

Live task events tell a client that a user's task list may have changed, so it
can refresh without waiting for its next poll. This is the first version, built
as a spike. It is off by default, needs PostgreSQL, and its contract can change.

## How it works

1. Triggers on `work_item`, `work_item_user`, and `process_instance` call
   `pg_notify`. PostgreSQL sends the message only if the change commits.
2. Each web process holds one `LISTEN` connection. It groups changes for up to
   250 ms, then looks up the candidates for each tenant in its own transaction.
3. `GET /v1.0/m8flow/task-events` streams the events to those candidates as
   Server-Sent Events.

An event for one user is sent at once. An event shared by several users, such as a
task for a group, goes to one stream every 50 ms in each web process, because
everyone who gets it fetches their tasks. Without this pacing, one task for 500
connected users blocked the API for about 11 seconds. The larger the group, the
longer its last members wait.

When the web process gets a stop signal, it closes its streams one by one over at
most 6 seconds, so that their clients don't all reconnect to another process at once.

The stream is served outside Flask, because a Flask response would hold one of
its ten threads for as long as the stream is open. Each login check still runs
through the normal Flask hooks and needs the same permission as
`GET /v1.0/tasks`. The check is repeated about every 60 seconds. A repeated check
saves nothing, because it uses the cookies from when the stream was opened. If it
saved, it would switch a user who has changed organization back to the old one.

| Event | Data |
|---|---|
| `task.created`, `task.updated`, `task.completed` | `task_id`, `process_instance_id`, `tenant_id` |
| `tasks.invalidated` | `tenant_id`. Refresh everything for that tenant. |

`process_instance_id` can be `null` if the task was deleted in the meantime.
Events can be repeated, reordered, or lost. Clients must fetch the real state
from the normal API, and poll when the stream is closed or answers 503.
Super-admins and service accounts can't subscribe yet.

## In the designer

The task inbox, the "My tasks" list on Home, and the task detail page use the stream
(`m8flow-designer/src/lib/taskEvents.ts`). Each tab opens one stream and shares it.

| Situation | What the page does |
|---|---|
| Stream open | Refresh on an event, and every 5 minutes |
| Stream closed, refused, or switched off | Poll every 30 seconds, and retry the stream |
| Stream opened again | Refresh at once |
| Tab hidden | Close the stream and stop polling. Refresh when the tab is shown. |
| 403 or 404 from the endpoint | Poll until the page is loaded again |

`tasks.invalidated` goes to everyone in the tenant, so each tab waits a random time
of up to 1 second before it refreshes.

The task detail page never replaces the form or what the user typed. It refreshes
the status, approval chain, and activity around it. If someone else completes the
task, or the process is suspended, terminated, or deleted, the page says so and
turns off **Submit**. After a suspended process resumes, the user can continue.

## Turn it on or off

Set `M8FLOW_TASK_EVENTS_ENABLED=true` on the backend and restart it. Then turn on
the switch in the database:

```sql
UPDATE m8flow_task_event_switch
   SET enabled = true, changed_by = 'your name', changed_at = now();
```

Set `enabled = false` to stop both the triggers and the streams. Triggers follow
from the next change, and web processes within about 10 seconds. No restart or
migration is needed.

The backend logs `task_events.state` when it gains or loses the listener. If the
database connection goes through a pooler that doesn't support `LISTEN`, the log
says so and the endpoint answers 503. A notification that fails never fails the
task change. It leaves a warning in the PostgreSQL log.

## Monitor it

When OpenTelemetry export is on, each web process sends these metrics. They have no
tenant label, because one listener serves all tenants. The names are as they appear
in Prometheus.

| Metric | What it shows |
|---|---|
| `task_events_streams_open` | Open streams |
| `task_events_streams_opened_total` | Streams accepted, including reconnections |
| `task_events_streams_refused_total` | Streams refused, by `reason`: `denied` (login or permission), `limit`, `unavailable` (listener lost or switch off), `check_failed` (server error) |
| `task_events_streams_closed_total` | Streams ended, by `reason`: for example `disconnected`, `token_expired`, `access_changed`, `not_reading`, `lost`, `off`, `stopped` |
| `task_events_deliveries_total` | Writes of one or more events to a stream |
| `task_events_delivery_duration_milliseconds` | Histogram. Time from receiving a database notification to writing it to a stream. It doesn't include the time from the commit to the notification, or the browser. |
| `task_events_fallbacks_total` | Times clients were told to refresh everything, by `reason`: `too_many_changes`, `client_queue_full`, `lookup_failed` |
| `task_events_listener_state` | 1 for the current `state`: `on`, `off`, or `lost` |
| `task_events_listener_last_check_seconds` | Unix time when the database last answered the listener, checked about every 10 seconds |
| `task_events_notify_queue_usage` | Used share of PostgreSQL's notification queue, from 0 to 1 |

The delivery time leaves out the deliberate wait of shared events.

The **M8Flow Live Task Events** dashboard in Grafana shows these metrics. Four alert
rules are in `docker/observability/grafana/provisioning/alerting/task-events.yml`:

| Alert | Severity | Fires when |
|---|---|---|
| Notification queue filling | Critical | The queue is over 10% full for 2 minutes. If it fills up, PostgreSQL fails the commits of task changes. |
| Listener lost | Warning | A web process can't receive notifications for 3 minutes. Its clients poll. |
| Streams refused | Warning | Streams are refused because of a limit or a server error |
| Slow delivery | Warning | The 95th percentile of the delivery time is over 1 second for 10 minutes |

The rules don't define who is notified. Set that in Grafana.

## Spike results

Measured on a 4-core development container with PostgreSQL 16, one web process,
10 tenants, 100 users, and about 10 task changes per second from another process.

| Measure | No streams | 500 streams |
|---|---|---|
| `GET /v1.0/tasks`, 95th percentile | 32.5 ms | 33.6 ms |
| Backend CPU | 34% of one core | 36% of one core |
| Backend memory | 160 MB | 169 MB |

- Commit to client: 164 ms median, 267 ms at the 95th percentile.
- 580 deliveries expected, none missing, and none to the wrong tenant or user.
- 500 streams opened at once in 5.7 seconds.
- Through nginx with the designer's configuration, a quiet stream stayed open
  past nginx's 60-second timeout, and events arrived without buffering.

These runs used m8flow's internal login tokens, not Keycloak tokens.

The integration tests also pass on PostgreSQL 15.19, the version Compose uses.
Sign-in was checked separately against Keycloak 26.8.2 with the repository's realm
setup:

- `submitter`, `reviewer`, `viewer`, and `editor` could open the stream.
- `editor`, as a member of two organizations, received only the events of the
  organization selected when the stream was opened.
- A stream closed when its Keycloak token expired.
- A role removed directly in Keycloak did not close the stream within 60 seconds.
  `GET /v1.0/tasks` also kept working for that user.

### Time to the updated screen

Measured in Chromium with a Keycloak sign-in, the production designer build behind
its nginx configuration, and PostgreSQL 15.19. One user had the inbox and Home
open while 30 workflows were started. This was a light load.

| List | Median | 95th percentile | Slowest |
|---|---|---|---|
| Home, "My tasks" | 348 ms | 620 ms | 868 ms |
| Inbox | 380 ms | 641 ms | 892 ms |

- After the access token expired, the page renewed it and reopened the stream.
- After the database listener was cut off, a new task appeared in 1.1 seconds.
- With the switch off, a new task appeared at the next poll, within 30 seconds.

On the task detail page, with text typed in the form:

| Change made elsewhere | Shown after | Runs |
|---|---|---|
| Task completed in another tab | 0.9 seconds, from the click | 2 |
| Process suspended | 0.8 seconds | 1 |
| Process terminated | 0.8 to 1.3 seconds | 18 |
| Process deleted | 0.8 to 1.3 seconds | 6 |

### Load test with two web processes

Two web processes behind nginx, on one 4-core container that also ran PostgreSQL
15.19, Keycloak, and the simulated clients. Each client behaved like the designer: it
fetched the inbox after each event. "Updated" means that the inbox response with the
change had arrived. About 10 task changes per second.

With 500 different users signed in through Keycloak, and the membership cache at 30
seconds:

| Measure | Polling every 30 seconds | Live, 500 streams |
|---|---|---|
| `GET /v1.0/tasks`, 95th percentile | 74 ms | 90–115 ms |
| Backend CPU for each process | 32% of one core | 29–30% of one core |
| Updated, median and 95th percentile | Up to 30 seconds | 227–233 ms and 364–389 ms |

With m8flow's internal tokens, 10 tenants of 50 users, and a task for all 50 members
of a group every 4 seconds:

| Measure | 500 streams | 1,000 streams |
|---|---|---|
| `GET /v1.0/tasks`, 95th percentile | 41–43 ms (28 ms with polling) | 79 ms |
| Personal task, 95th percentile | 369–583 ms | 425 ms |
| Group task, 95th percentile | 1.7–1.9 seconds | 4.6 seconds |

- No change was missed in these runs.
- One process was stopped with 250 of the 500 streams open, in two runs. It exited in
  about 8 seconds, and its clients were connected to the other process within 11
  seconds. Updates were slow during that time: in the worse run, 31 of 700 took
  over 10 seconds.
- Opening 500 streams at once took 7 seconds with internal tokens and 19 seconds
  with Keycloak sign-ins, because each one is checked.

In a real browser with the inbox open during the run with 500 Keycloak users, 20 of
20 new tasks appeared: 282 ms median, 443 ms at the 95th percentile.

A task for all 500 connected users, repeated every 10 seconds, is beyond what this
setup handles in time. Each process needs about 12 seconds to reach its 250 streams,
so nearly half of the updates weren't shown within 10 seconds. The rest of the
API stayed usable: `GET /v1.0/tasks` took 755 ms at the 95th percentile, and personal
tasks were updated in 1.6 seconds. Without pacing, that request took 11 seconds.

Streams stay on the process they first connect to. If one process is ready before the
others after a restart, it can hold nearly all of them until they reconnect. Each
stream also uses two of nginx's connections, so nginx's default of 1,024 for each
worker allows about 500 streams.

### Findings to act on

- **Token renewal behind nginx.** Renewing a token failed with a 502, because the
  response headers didn't fit nginx's default buffer. This affected every page, not
  only live updates. The designer's nginx configuration now sets a larger buffer.
  Another proxy in front of the backend might need the same.
- **Shutdown.** Uvicorn waits for open streams forever. The backend now closes them
  itself when it gets the stop signal. As a second safeguard, the launcher passes
  `--timeout-graceful-shutdown 10` when the feature is enabled. Any deployment
  that starts Uvicorn another way needs the same option.
- **Keycloak load.** With the membership cache off, each check makes three
  Keycloak calls, plus one for each additional organization the user belongs to
  (measured). By calculation, 500 streams checked every 60 seconds add about
  25 calls per second per web process. Set
  `M8FLOW_AUTH_MEMBERSHIP_CACHE_TTL_SECONDS`, which only helps across streams of
  the same user, or check less often.
- **Who can change the switch.** The Compose setup uses one database role for
  migrations and for the app. That role owns the switch table, so the app could
  change it. A read-only switch needs separate roles.

### Not yet tested

- The EKS ingress, and each environment's real database connection
- More than two web processes, or processes on separate machines
