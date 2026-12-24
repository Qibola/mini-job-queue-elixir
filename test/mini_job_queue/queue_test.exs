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
    assert Queue.counts(Queue.new()) == %{available: 0, executing: 0, completed: 0, failed: 0}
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
    queue = enqueue_all(Queue.new(), [:ok, :boom])
    {:ok, ok, queue} = Queue.claim(queue)
    {:ok, boom, queue} = Queue.claim(queue)

    {:ok, queue} = Queue.complete(queue, ok.id)
    {:ok, queue} = Queue.fail(queue, boom.id, :exploded)

    assert Queue.get(queue, ok.id).state == :completed
    assert %Job{state: :failed, errors: [:exploded]} = Queue.get(queue, boom.id)
    assert Queue.counts(queue) == %{available: 0, executing: 0, completed: 1, failed: 1}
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
