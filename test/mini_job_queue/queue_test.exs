defmodule MiniJobQueue.QueueTest do
  use ExUnit.Case, async: true
  doctest MiniJobQueue.Queue

  alias MiniJobQueue.{Job, Queue}

  defp enqueue_all(queue, args_list) do
    Enum.reduce(args_list, queue, fn args, q ->
      q |> Queue.enqueue(TestWorker, args) |> elem(1)
    end)
  end

  test "a new queue is empty" do
    assert Queue.claim(Queue.new()) == :empty

    assert Queue.counts(Queue.new()) == %{
             scheduled: 0,
             available: 0,
             executing: 0,
             retryable: 0,
             completed: 0,
             failed: 0
           }
  end

  test "enqueue gives each job a new id and stores it as available" do
    {first, queue} = Queue.enqueue(Queue.new(), TestWorker, :a)
    {second, queue} = Queue.enqueue(queue, TestWorker, :b)

    assert first.id == 1
    assert second.id == 2
    assert %Job{state: :available, attempt: 0, args: :b} = Queue.get(queue, 2)
  end

  test "jobs are claimed in first-in, first-out order" do
    queue = enqueue_all(Queue.new(), [:a, :b, :c])

    {:ok, a, queue} = Queue.claim(queue)
    {:ok, b, queue} = Queue.claim(queue)
    {:ok, c, queue} = Queue.claim(queue)

    assert Enum.map([a, b, c], & &1.args) == [:a, :b, :c]
    assert Queue.claim(queue) == :empty
  end

  test "claim marks the job executing and counts the attempt" do
    {job, queue} = Queue.enqueue(Queue.new(), TestWorker, :a)
    {:ok, claimed, queue} = Queue.claim(queue)

    assert claimed.state == :executing
    assert claimed.attempt == 1
    assert Queue.get(queue, job.id) == claimed
  end

  test "complete and fail finish an executing job" do
    queue = enqueue_all(Queue.new(), [:ok])
    {_, queue} = Queue.enqueue(queue, TestWorker, :boom, max_attempts: 1)
    {:ok, ok, queue} = Queue.claim(queue)
    {:ok, boom, queue} = Queue.claim(queue)

    {:ok, queue} = Queue.complete(queue, ok.id)
    {:ok, queue} = Queue.fail(queue, boom.id, :exploded)

    assert Queue.get(queue, ok.id).state == :completed
    assert %Job{state: :failed, errors: [:exploded]} = Queue.get(queue, boom.id)

    assert Queue.counts(queue) == %{
             scheduled: 0,
             available: 0,
             executing: 0,
             retryable: 0,
             completed: 1,
             failed: 1
           }
  end

  test "a failed job with attempts left is retryable, then fails for good" do
    {%Job{id: id}, queue} = Queue.enqueue(Queue.new(), TestWorker, :a, max_attempts: 2)

    {:ok, _, queue} = Queue.claim(queue)
    {:ok, queue} = Queue.fail(queue, id, :first)
    assert Queue.get(queue, id).state == :retryable
    assert Queue.claim(queue) == :empty

    {:ok, queue} = Queue.release(queue, id)
    {:ok, %Job{attempt: 2}, queue} = Queue.claim(queue)
    {:ok, queue} = Queue.fail(queue, id, :second)
    assert %Job{state: :failed, errors: [:second, :first]} = Queue.get(queue, id)
  end

  test "a released job goes to the back of the queue" do
    queue = enqueue_all(Queue.new(), [:a, :b])
    {:ok, a, queue} = Queue.claim(queue)
    {:ok, queue} = Queue.fail(queue, a.id, :boom)
    {:ok, queue} = Queue.release(queue, a.id)

    {:ok, %Job{args: :b}, queue} = Queue.claim(queue)
    {:ok, %Job{args: :a}, _queue} = Queue.claim(queue)
  end

  test "a scheduled job can't be claimed until it is released" do
    {later, queue} = Queue.enqueue(Queue.new(), TestWorker, :later, schedule_in: 1_000)
    {_, queue} = Queue.enqueue(queue, TestWorker, :now, schedule_in: 0)

    assert later.state == :scheduled
    assert %{scheduled: 1, available: 1} = Queue.counts(queue)
    {:ok, %Job{args: :now}, queue} = Queue.claim(queue)
    assert Queue.claim(queue) == :empty

    {:ok, queue} = Queue.release(queue, later.id)
    assert {:ok, %Job{args: :later, attempt: 1}, _queue} = Queue.claim(queue)
  end

  test "only scheduled and retryable jobs can be released" do
    {job, queue} = Queue.enqueue(Queue.new(), TestWorker, :a)

    assert Queue.release(queue, job.id) == {:error, :not_releasable}
    assert Queue.release(queue, 99) == {:error, :not_found}
  end

  test "only executing jobs can be finished" do
    {job, queue} = Queue.enqueue(Queue.new(), TestWorker, :a)

    assert Queue.complete(queue, job.id) == {:error, :not_executing}
    assert Queue.fail(queue, 99, :nope) == {:error, :not_found}

    {:ok, _, queue} = Queue.claim(queue)
    {:ok, queue} = Queue.complete(queue, job.id)
    assert Queue.complete(queue, job.id) == {:error, :not_executing}
  end
end
