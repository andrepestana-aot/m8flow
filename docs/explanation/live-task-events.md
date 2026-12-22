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

Watch the last one most closely. If the queue fills up, PostgreSQL fails the commits
of task changes. Useful alert conditions:

```promql
max(task_events_notify_queue_usage) > 0.1
max by (instance) (task_events_listener_state{state="lost"}) == 1
time() - max by (instance) (task_events_listener_last_check_seconds) > 120
```

The repository doesn't include a dashboard or alert rules for these metrics yet.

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

### Findings to act on

- **Token renewal behind nginx.** Renewing a token failed with a 502, because the
  response headers didn't fit nginx's default buffer. This affected every page, not
  only live updates. The designer's nginx configuration now sets a larger buffer.
  Another proxy in front of the backend might need the same.
- **Shutdown.** Uvicorn waits for open streams forever. The launcher now passes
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
- Time to the updated screen with hundreds of open streams
