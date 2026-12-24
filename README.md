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
# or: {:ok, queue} = Queue.fail(queue, job.id, :timeout)

Queue.counts(queue)
#=> %{available: 0, executing: 0, completed: 1, failed: 0}
```

Each `MiniJobQueue.Job` carries its worker module, args, state
(`:available`, `:executing`, `:completed`, `:failed`), attempt count and
recorded errors. Jobs are claimed first-in, first-out, and only an
executing job can be completed or failed.

## Roadmap

- [x] Scaffold + in-memory queue
- [ ] Supervised workers
- [ ] Retries with backoff
- [ ] Concurrency limits + scheduled jobs
- [ ] Disk persistence + recovery
- [ ] Telemetry + polish
