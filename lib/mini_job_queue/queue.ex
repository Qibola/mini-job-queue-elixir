defmodule MiniJobQueue.Queue do
  @moduledoc """
  A pure, in-memory job queue.

  Jobs wait in first-in, first-out order. `claim/1` hands out the oldest
  waiting job and marks it `:executing`; the caller then reports the result
  with `complete/2` or `fail/3`. Every function returns a new queue, so the
  queue has no process of its own and is easy to test.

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

  @doc "Adds a job for `worker` with `args` to the back of the queue."
  @spec enqueue(t(), module(), term()) :: {Job.t(), t()}
  def enqueue(%__MODULE__{} = queue, worker, args) when is_atom(worker) do
    job = %Job{id: queue.next_id, worker: worker, args: args}

    queue = %{
      queue
      | waiting: :queue.in(job.id, queue.waiting),
        jobs: Map.put(queue.jobs, job.id, job),
        next_id: queue.next_id + 1
    }

    {job, queue}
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

  @doc "Marks an executing job `:failed` and records `reason` in its errors."
  @spec fail(t(), pos_integer(), term()) :: {:ok, t()} | {:error, :not_found | :not_executing}
  def fail(queue, id, reason) do
    finish(queue, id, fn job -> %{job | state: :failed, errors: [reason | job.errors]} end)
  end

  @doc "Returns the job with `id`, or `nil`."
  @spec get(t(), pos_integer()) :: Job.t() | nil
  def get(%__MODULE__{} = queue, id), do: Map.get(queue.jobs, id)

  @doc "Returns how many jobs are in each state."
  @spec counts(t()) :: %{Job.state() => non_neg_integer()}
  def counts(%__MODULE__{} = queue) do
    base = %{available: 0, executing: 0, completed: 0, failed: 0}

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
