defmodule MiniJobQueue.Queue do
  @moduledoc """
  A pure, in-memory job queue.

  Jobs wait in first-in, first-out order. `claim/1` hands out the oldest
  waiting job and marks it `:executing`; the caller then reports the result
  with `complete/2` or `fail/3`. A failed job with attempts left becomes
  `:retryable`, and a job enqueued with a delay is `:scheduled`. Neither can be
  claimed until `release/2` puts it in line; the queue doesn't track time, so
  the caller decides when. Every function returns a new queue, so the queue has
  no process of its own and is easy to test.

      iex> alias MiniJobQueue.Queue
      iex> {job, queue} = Queue.new() |> Queue.enqueue(MyWorker, %{n: 1})
      iex> {:ok, claimed, queue} = Queue.claim(queue)
      iex> claimed.id == job.id and claimed.state == :executing
      true
      iex> {:ok, queue} = Queue.complete(queue, job.id)
      iex> Queue.get(queue, job.id).state
      :completed
  """

  alias MiniJobQueue.Job

  defstruct waiting: :queue.new(), jobs: %{}, next_id: 1

  @opaque t :: %__MODULE__{
            waiting: :queue.queue(pos_integer()),
            jobs: %{pos_integer() => Job.t()},
            next_id: pos_integer()
          }

  @doc "Returns an empty queue."
  @spec new() :: t()
  def new, do: %__MODULE__{}

  @doc """
  Adds a job for `worker` with `args` to the back of the queue.

  With a `:schedule_in` above 0 the job is stored as `:scheduled` instead, and
  joins the back of the queue when it is released.

  See `MiniJobQueue.Job.validate_opts!/1` for the options.
  """
  @spec enqueue(t(), module(), term(), keyword()) :: {Job.t(), t()}
  def enqueue(%__MODULE__{} = queue, worker, args, opts \\ []) when is_atom(worker) do
    opts = Job.validate_opts!(opts)
    id = queue.next_id
    scheduled? = opts[:schedule_in] > 0

    job = %Job{
      id: id,
      worker: worker,
      args: args,
      state: if(scheduled?, do: :scheduled, else: :available),
      max_attempts: opts[:max_attempts]
    }

    waiting = if scheduled?, do: queue.waiting, else: :queue.in(id, queue.waiting)
    jobs = Map.put(queue.jobs, id, job)

    {job, %{queue | waiting: waiting, jobs: jobs, next_id: id + 1}}
  end

  @doc """
  Takes the oldest waiting job, marks it `:executing` and counts the attempt.

  Returns `:empty` when no job is waiting.
  """
  @spec claim(t()) :: {:ok, Job.t(), t()} | :empty
  def claim(%__MODULE__{} = queue) do
    case :queue.out(queue.waiting) do
      {:empty, _} ->
        :empty

      {{:value, id}, waiting} ->
        job = %{queue.jobs[id] | state: :executing, attempt: queue.jobs[id].attempt + 1}
        {:ok, job, %{queue | waiting: waiting, jobs: Map.put(queue.jobs, id, job)}}
    end
  end

  @doc "Marks an executing job `:completed`."
  @spec complete(t(), pos_integer()) :: {:ok, t()} | {:error, :not_found | :not_executing}
  def complete(queue, id), do: finish(queue, id, fn job -> %{job | state: :completed} end)

  @doc """
  Records a failed attempt of an executing job, with `reason` in its errors.

  The job becomes `:retryable` if it has attempts left, and `:failed` if not.
  """
  @spec fail(t(), pos_integer(), term()) :: {:ok, t()} | {:error, :not_found | :not_executing}
  def fail(queue, id, reason) do
    finish(queue, id, fn job ->
      state = if job.attempt < job.max_attempts, do: :retryable, else: :failed
      %{job | state: state, errors: [reason | job.errors]}
    end)
  end

  @doc "Puts a `:scheduled` or `:retryable` job at the back of the queue, ready to run."
  @spec release(t(), pos_integer()) :: {:ok, t()} | {:error, :not_found | :not_releasable}
  def release(%__MODULE__{} = queue, id) do
    case Map.fetch(queue.jobs, id) do
      {:ok, %Job{state: state} = job} when state in [:scheduled, :retryable] ->
        jobs = Map.put(queue.jobs, id, %{job | state: :available})
        {:ok, %{queue | waiting: :queue.in(id, queue.waiting), jobs: jobs}}

      {:ok, _job} ->
        {:error, :not_releasable}

      :error ->
        {:error, :not_found}
    end
  end

  @doc "Returns the job with `id`, or `nil`."
  @spec get(t(), pos_integer()) :: Job.t() | nil
  def get(%__MODULE__{} = queue, id), do: Map.get(queue.jobs, id)

  @doc "Returns the jobs in `state`, oldest first."
  @spec list(t(), Job.state()) :: [Job.t()]
  def list(%__MODULE__{} = queue, state) do
    queue.jobs
    |> Map.values()
    |> Enum.filter(&(&1.state == state))
    |> Enum.sort_by(& &1.id)
  end

  @doc "Returns how many jobs are in each state."
  @spec counts(t()) :: %{Job.state() => non_neg_integer()}
  def counts(%__MODULE__{} = queue) do
    base = %{scheduled: 0, available: 0, executing: 0, retryable: 0, completed: 0, failed: 0}

    Enum.reduce(Map.values(queue.jobs), base, fn job, acc ->
      Map.update!(acc, job.state, &(&1 + 1))
    end)
  end

  defp finish(%__MODULE__{} = queue, id, update) do
    case Map.fetch(queue.jobs, id) do
      {:ok, %Job{state: :executing} = job} ->
        {:ok, %{queue | jobs: Map.put(queue.jobs, id, update.(job))}}

      {:ok, _job} ->
        {:error, :not_executing}

      :error ->
        {:error, :not_found}
    end
  end
end
