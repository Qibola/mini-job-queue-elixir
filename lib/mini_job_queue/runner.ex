defmodule MiniJobQueue.Runner do
  @moduledoc """
  A process that owns a `MiniJobQueue.Queue` and runs its jobs.

  Each job runs in its own task under a `Task.Supervisor`, started with
  `Task.Supervisor.async_nolink/2`, so a worker that raises or exits only
  takes down its own task. The runner monitors every task: a normal reply
  completes or fails the job by its return value, and a `:DOWN` message
  fails it with the crash reason.

  A failed job with attempts left is retried after a backoff. The runner
  sets a timer with `Process.send_after/3` instead of sleeping, so it keeps
  serving other jobs in the meantime.

      {:ok, job} = Runner.enqueue(runner, MyWorker, %{n: 1})
      {:ok, %Job{state: :completed}} = Runner.await(runner, job.id)

  For now every waiting job starts as soon as it is enqueued. Concurrency
  limits come in a later roadmap step.
  """

  use GenServer

  alias MiniJobQueue.{Backoff, Job, Queue}

  @doc """
  Starts a runner.

  Options:

    * `:task_supervisor` (required) - the `Task.Supervisor` that runs jobs
    * `:name` - optional name to register the runner under
    * `:backoff` - a function from the failed attempt's number to the wait in
      milliseconds before the next one (default `MiniJobQueue.Backoff.delay/1`)
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name)
    GenServer.start_link(__MODULE__, opts, if(name, do: [name: name], else: []))
  end

  @doc """
  Enqueues a job for `worker` with `args` and starts it.

  Pass `max_attempts: n` to set how many times it may run in total. Invalid
  options raise in the caller, not in the runner.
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
  attempts, so allow for the backoff when choosing `timeout`.

  Returns `{:error, :not_found}` for an unknown id. Exits if `timeout`
  milliseconds pass first.
  """
  @spec await(GenServer.server(), pos_integer(), timeout()) ::
          {:ok, Job.t()} | {:error, :not_found}
  def await(runner, id, timeout \\ 5_000), do: GenServer.call(runner, {:await, id}, timeout)

  @impl true
  def init(opts) do
    state = %{
      queue: Queue.new(),
      task_supervisor: Keyword.fetch!(opts, :task_supervisor),
      backoff: Keyword.get(opts, :backoff, &Backoff.delay/1),
      # task monitor ref => job id
      running: %{},
      # job id => callers waiting in await/3
      waiters: %{}
    }

    {:ok, state}
  end

  @impl true
  def handle_call({:enqueue, worker, args, opts}, _from, state) do
    {job, queue} = Queue.enqueue(state.queue, worker, args, opts)
    {:reply, {:ok, job}, dispatch(%{state | queue: queue})}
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

  def handle_info({:retry, id}, state) do
    {:ok, queue} = Queue.release(state.queue, id)
    {:noreply, dispatch(%{state | queue: queue})}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # Starts a task for every waiting job.
  defp dispatch(state) do
    case Queue.claim(state.queue) do
      :empty ->
        state

      {:ok, job, queue} ->
        task =
          Task.Supervisor.async_nolink(state.task_supervisor, fn ->
            job.worker.perform(job.args)
          end)

        dispatch(%{state | queue: queue, running: Map.put(state.running, task.ref, job.id)})
    end
  end

  defp finish(state, ref, outcome) do
    {id, running} = Map.pop!(state.running, ref)

    {:ok, queue} =
      case outcome do
        :ok -> Queue.complete(state.queue, id)
        {:error, reason} -> Queue.fail(state.queue, id, reason)
      end

    settle(Queue.get(queue, id), %{state | queue: queue, running: running})
  end

  # Schedules the next attempt, or tells the waiting callers the job is done.
  defp settle(%Job{state: :retryable} = job, state) do
    Process.send_after(self(), {:retry, job.id}, state.backoff.(job.attempt))
    state
  end

  defp settle(job, state) do
    {callers, waiters} = Map.pop(state.waiters, job.id, [])
    Enum.each(callers, &GenServer.reply(&1, {:ok, job}))
    %{state | waiters: waiters}
  end
end
