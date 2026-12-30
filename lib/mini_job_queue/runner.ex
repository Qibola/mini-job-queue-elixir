defmodule MiniJobQueue.Runner do
  @moduledoc """
  A process that owns a `MiniJobQueue.Queue` and runs its jobs.

  Each job runs in its own task under a `Task.Supervisor`, started with
  `Task.Supervisor.async_nolink/2`, so a worker that raises or exits only
  takes down its own task. The runner monitors every task: a normal reply
  completes or fails the job by its return value, and a `:DOWN` message
  fails it with the crash reason.

  At most `:limit` jobs run at once. The rest wait in the queue, and each
  time a job finishes the runner starts the oldest one waiting.

  A failed job with attempts left is retried after a backoff, and a job
  enqueued with `:schedule_in` starts after that delay. The runner sets a
  timer with `Process.send_after/3` instead of sleeping, so it keeps serving
  other jobs in the meantime, and a job on a timer doesn't count towards the
  limit. When the timer fires the job joins the back of the queue, so on a
  busy runner it can start later than its delay, but never earlier.

  With a `:path`, the runner saves its queue to that file on every change and
  loads it again when it starts (see `MiniJobQueue.Store`). A change is saved
  before a caller hears about it and before a claimed job's task starts. Jobs
  that were executing when the runner stopped may or may not have finished,
  so that attempt counts as failed with the reason `:interrupted`, and they
  are retried if they have attempts left. If a save fails the runner crashes,
  rather than accept jobs it can't keep.

      {:ok, job} = Runner.enqueue(runner, MyWorker, %{n: 1})
      {:ok, %Job{state: :completed}} = Runner.await(runner, job.id)
  """

  use GenServer

  alias MiniJobQueue.{Backoff, Job, Queue, Store}

  @default_limit 10

  # The longest timer Process.send_after/3 accepts.
  @max_timer 4_294_967_295

  @doc """
  Starts a runner.

  Options:

    * `:task_supervisor` (required) - the `Task.Supervisor` that runs jobs
    * `:name` - optional name to register the runner under
    * `:limit` - how many jobs may run at once (default `#{@default_limit}`)
    * `:backoff` - a function from the failed attempt's number to the wait in
      milliseconds before the next one (default `MiniJobQueue.Backoff.delay/1`)
    * `:path` - a file to keep the queue in, used by this runner only (default
      `nil`, which keeps it in memory). Returns `{:error, {:load_failed, path,
      reason}}` if the file exists but can't be loaded

  Raises `ArgumentError` if `:limit` is not a positive integer.
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name)
    opts = Keyword.put_new(opts, :limit, @default_limit)
    limit = opts[:limit]

    unless is_integer(limit) and limit > 0 do
      raise ArgumentError, ":limit must be a positive integer, got: #{inspect(limit)}"
    end

    GenServer.start_link(__MODULE__, opts, if(name, do: [name: name], else: []))
  end

  @doc """
  Enqueues a job for `worker` with `args`. It starts once it is due and the
  runner has a free slot.

  Pass `max_attempts: n` to set how many times it may run in total, and
  `schedule_in: ms` to delay its first run. Invalid options raise in the
  caller, not in the runner.
  """
  @spec enqueue(GenServer.server(), module(), term(), keyword()) :: {:ok, Job.t()}
  def enqueue(runner, worker, args, opts \\ []) when is_atom(worker) do
    GenServer.call(runner, {:enqueue, worker, args, Job.validate_opts!(opts)})
  end

  @doc "Returns the job with `id`, or `nil`."
  @spec get(GenServer.server(), pos_integer()) :: Job.t() | nil
  def get(runner, id), do: GenServer.call(runner, {:get, id})

  @doc "Returns how many jobs are in each state."
  @spec counts(GenServer.server()) :: %{Job.state() => non_neg_integer()}
  def counts(runner), do: GenServer.call(runner, :counts)

  @doc """
  Waits until the job with `id` has completed or failed, and returns it.

  Retries count as part of the wait: a job only fails once it is out of
  attempts. Allow for the backoff, any `:schedule_in` delay and time spent
  queued behind other jobs when choosing `timeout`.

  Returns `{:error, :not_found}` for an unknown id. Exits if `timeout`
  milliseconds pass first.
  """
  @spec await(GenServer.server(), pos_integer(), timeout()) ::
          {:ok, Job.t()} | {:error, :not_found}
  def await(runner, id, timeout \\ 5_000), do: GenServer.call(runner, {:await, id}, timeout)

  @impl true
  def init(opts) do
    path = opts[:path]

    case if(path, do: Store.load(path), else: {:ok, Queue.new(), %{}}) do
      {:ok, queue, due} ->
        state = %{
          queue: queue,
          path: path,
          task_supervisor: Keyword.fetch!(opts, :task_supervisor),
          limit: Keyword.fetch!(opts, :limit),
          backoff: Keyword.get(opts, :backoff, &Backoff.delay/1),
          # scheduled or retryable job id => system time it is due, in ms
          due: due,
          # task monitor ref => job id
          running: %{},
          # job id => callers waiting in await/3
          waiters: %{}
        }

        {:ok, state, {:continue, :recover}}

      {:error, reason} ->
        {:stop, {:load_failed, path, reason}}
    end
  end

  # Picks up a loaded queue: restarts its timers, then fails the attempts that
  # were cut off. An empty queue has nothing to recover.
  @impl true
  def handle_continue(:recover, state) do
    now = System.system_time(:millisecond)
    Enum.each(state.due, fn {id, due_at} -> start_timer(id, due_at - now) end)

    state =
      state.queue
      |> Queue.list(:executing)
      |> Enum.reduce(state, &record(&2, &1.id, {:error, :interrupted}))

    {:noreply, dispatch(state)}
  end

  @impl true
  def handle_call({:enqueue, worker, args, opts}, _from, state) do
    {job, queue} = Queue.enqueue(state.queue, worker, args, opts)
    state = %{state | queue: queue}

    state =
      if job.state == :scheduled, do: release_after(state, job, opts[:schedule_in]), else: state

    {:reply, {:ok, job}, dispatch(state)}
  end

  def handle_call({:get, id}, _from, state), do: {:reply, Queue.get(state.queue, id), state}

  def handle_call(:counts, _from, state), do: {:reply, Queue.counts(state.queue), state}

  def handle_call({:await, id}, from, state) do
    case Queue.get(state.queue, id) do
      nil ->
        {:reply, {:error, :not_found}, state}

      %Job{state: done} = job when done in [:completed, :failed] ->
        {:reply, {:ok, job}, state}

      _pending ->
        waiters = Map.update(state.waiters, id, [from], &[from | &1])
        {:noreply, %{state | waiters: waiters}}
    end
  end

  @impl true
  def handle_info({ref, result}, state) when is_map_key(state.running, ref) do
    Process.demonitor(ref, [:flush])

    outcome =
      case result do
        :ok -> :ok
        {:ok, _value} -> :ok
        {:error, reason} -> {:error, reason}
        other -> {:error, {:unexpected_return, other}}
      end

    {:noreply, finish(state, ref, outcome)}
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, state)
      when is_map_key(state.running, ref) do
    {:noreply, finish(state, ref, {:error, {:exit, reason}})}
  end

  def handle_info({:release, id}, state) do
    {:ok, queue} = Queue.release(state.queue, id)
    {:noreply, dispatch(%{state | queue: queue, due: Map.delete(state.due, id)})}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # Claims waiting jobs up to the limit, saves the queue, then starts their
  # tasks. Saving first means a job that takes the VM down with it has already
  # used up an attempt, so it can't crash every restart forever.
  defp dispatch(state) do
    {jobs, queue} = claim(state.queue, state.limit - map_size(state.running), [])
    state = %{state | queue: queue}
    save(state)
    Enum.reduce(jobs, state, &start_task/2)
  end

  # Claims up to `slots` jobs, oldest first.
  defp claim(queue, slots, jobs) when slots <= 0, do: {Enum.reverse(jobs), queue}

  defp claim(queue, slots, jobs) do
    case Queue.claim(queue) do
      :empty -> {Enum.reverse(jobs), queue}
      {:ok, job, queue} -> claim(queue, slots - 1, [job | jobs])
    end
  end

  defp save(%{path: nil}), do: :ok
  defp save(state), do: :ok = Store.save(state.path, state.queue, state.due)

  defp start_task(job, state) do
    task =
      Task.Supervisor.async_nolink(state.task_supervisor, fn ->
        job.worker.perform(job.args)
      end)

    %{state | running: Map.put(state.running, task.ref, job.id)}
  end

  # Records the outcome, gives the freed slot to the next waiting job, then
  # answers any callers waiting for this one.
  defp finish(state, ref, outcome) do
    {id, running} = Map.pop!(state.running, ref)

    %{state | running: running}
    |> record(id, outcome)
    |> dispatch()
    |> notify(id)
  end

  # Updates the job, and starts the timer for its next attempt if it has one.
  defp record(state, id, :ok) do
    {:ok, queue} = Queue.complete(state.queue, id)
    %{state | queue: queue}
  end

  defp record(state, id, {:error, reason}) do
    {:ok, queue} = Queue.fail(state.queue, id, reason)
    state = %{state | queue: queue}

    case Queue.get(queue, id) do
      %Job{state: :retryable} = job -> release_after(state, job, state.backoff.(job.attempt))
      _failed -> state
    end
  end

  # Tells the waiting callers if the job is done for good.
  defp notify(state, id) do
    case Queue.get(state.queue, id) do
      %Job{state: done} = job when done in [:completed, :failed] ->
        {callers, waiters} = Map.pop(state.waiters, id, [])
        Enum.each(callers, &GenServer.reply(&1, {:ok, job}))
        %{state | waiters: waiters}

      _pending ->
        state
    end
  end

  defp release_after(state, job, ms) do
    start_timer(job.id, ms)
    %{state | due: Map.put(state.due, job.id, System.system_time(:millisecond) + ms)}
  end

  # Clamped because a loaded due time can be in the past, or far in the future
  # if the system clock was moved back.
  defp start_timer(id, ms) do
    Process.send_after(self(), {:release, id}, ms |> max(0) |> min(@max_timer))
  end
end
