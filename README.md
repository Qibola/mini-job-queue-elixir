# mini-job-queue-elixir

A small Oban-style job queue with retries and backoff, written in Elixir
from scratch (no Oban). It is a learning project for Task.Supervisor,
crash recovery and telemetry.

## Usage

There are no dependencies. From the repo root:

```
mix test
```

### The in-memory queue

`MiniJobQueue.Queue` is pure: every function takes a queue and returns a
new one, so there is no process yet and tests need no setup.

```elixir
alias MiniJobQueue.Queue

{job, queue} = Queue.new() |> Queue.enqueue(MyWorker, %{email: "a@example.com"})

{:ok, job, queue} = Queue.claim(queue)   # oldest waiting job, now :executing
{:ok, queue} = Queue.complete(queue, job.id)
# or: {:ok, queue} = Queue.fail(queue, job.id, :timeout)   # now :retryable
#     {:ok, queue} = Queue.release(queue, job.id)          # back in line

Queue.counts(queue)
#=> %{scheduled: 0, available: 0, executing: 0, retryable: 0, completed: 1, failed: 0}
```

Each `MiniJobQueue.Job` carries its worker module, args, state
(`:scheduled`, `:available`, `:executing`, `:retryable`, `:completed`,
`:failed`), attempt count and recorded errors. Jobs are claimed first-in,
first-out, and only an executing job can be completed or failed.

### Supervised workers

A worker is any module that implements the `MiniJobQueue.Worker`
behaviour:

```elixir
defmodule SendEmail do
  @behaviour MiniJobQueue.Worker

  @impl true
  def perform(%{email: email}), do: Mailer.deliver(email)
end
```

`MiniJobQueue.Runner` is a GenServer that owns a queue and starts each job
in its own task with `Task.Supervisor.async_nolink/2`. The application
starts a default runner, registered as `MiniJobQueue.Runner`, plus the
`MiniJobQueue.TaskSupervisor` it uses:

```elixir
alias MiniJobQueue.Runner

{:ok, job} = Runner.enqueue(Runner, SendEmail, %{email: "a@example.com"})
{:ok, job} = Runner.await(Runner, job.id)   # blocks until it finishes
job.state
#=> :completed
```

Returning `:ok` or `{:ok, value}` completes the job. Returning
`{:error, reason}` or anything unexpected fails the attempt, and so does a
worker that raises or exits: the runner monitors each task, so a crash only
kills that task and is recorded in the job's errors as `{:exit, reason}`.

### Retries with backoff

A job runs up to 3 times by default. After a failed attempt it becomes
`:retryable`, waits, and runs again; when it is out of attempts it is
`:failed`. Set the limit per job:

```elixir
Runner.enqueue(Runner, SendEmail, %{email: "a@example.com"}, max_attempts: 5)
```

`MiniJobQueue.Backoff` picks the wait: 1 s, 2 s, 4 s and so on, capped at
60 s, then shortened by a random amount of up to half, so jobs that failed
together don't all retry together. A runner takes its own `:backoff`
function from attempt number to milliseconds:

```elixir
Runner.start_link(
  task_supervisor: MiniJobQueue.TaskSupervisor,
  backoff: &MiniJobQueue.Backoff.delay(&1, base: 200, max: 5_000)
)
```

Because a job can run more than once, workers should be safe to repeat.

### Concurrency limits

A runner starts at most `:limit` jobs at once, 10 by default. The rest wait
in line, and each finished job makes room for the oldest one waiting:

```elixir
Runner.start_link(task_supervisor: MiniJobQueue.TaskSupervisor, limit: 2)
```

### Scheduled jobs

Pass `:schedule_in` to delay a job's first run by some milliseconds (up to
about 49 days):

```elixir
{:ok, job} = Runner.enqueue(Runner, SendEmail, %{email: "a@example.com"}, schedule_in: 60_000)
job.state
#=> :scheduled
```

Scheduled jobs, like jobs waiting to retry, don't count towards the limit.
When the delay has passed the job joins the back of the line, so on a busy
runner it can start late, but never early. Schedules live in memory for now,
so they are lost if the runner stops.

## Roadmap

- [x] Scaffold + in-memory queue
- [x] Supervised workers
- [x] Retries with backoff
- [x] Concurrency limits + scheduled jobs
- [ ] Disk persistence + recovery
- [ ] Telemetry + polish
