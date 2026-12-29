defmodule MiniJobQueue.RunnerTest do
  use ExUnit.Case, async: true

  alias MiniJobQueue.{Job, Runner}

  defmodule TestWorker do
    @behaviour MiniJobQueue.Worker

    @impl true
    def perform({:ok, pid}) do
      send(pid, {:ran, self()})
      :ok
    end

    def perform(:ok_value), do: {:ok, 42}
    def perform(:error), do: {:error, :boom}
    def perform(:odd), do: :what
    def perform(:raise), do: raise("kaboom")
    def perform(:exit), do: exit(:shutdown_now)

    # Fails until `counter` has reached `succeed_on` runs.
    def perform({:flaky, counter, succeed_on}) do
      :counters.add(counter, 1, 1)
      run = :counters.get(counter, 1)
      if run >= succeed_on, do: :ok, else: {:error, {:run, run}}
    end

    def perform({:block, pid}) do
      send(pid, {:started, self()})

      receive do
        :go -> :ok
      end
    end
  end

  # Polls the runner state until `count` callers are waiting on `id`.
  defp wait_for_waiters(runner, id, count) do
    unless length(Map.get(:sys.get_state(runner).waiters, id, [])) == count do
      wait_for_waiters(runner, id, count)
    end
  end

  setup do
    sup = start_supervised!({Task.Supervisor, []})
    runner = start_supervised!({Runner, task_supervisor: sup})
    %{runner: runner, sup: sup}
  end

  test "runs a job in a task and marks it completed", %{runner: runner} do
    {:ok, job} = Runner.enqueue(runner, TestWorker, {:ok, self()})

    assert {:ok, %Job{state: :completed, attempt: 1}} = Runner.await(runner, job.id)
    assert_received {:ran, task_pid}
    refute task_pid == runner
  end

  test "{:ok, value} also completes the job", %{runner: runner} do
    {:ok, job} = Runner.enqueue(runner, TestWorker, :ok_value)
    assert {:ok, %Job{state: :completed}} = Runner.await(runner, job.id)
  end

  test "{:error, reason} fails the job with that reason", %{runner: runner} do
    {:ok, job} = Runner.enqueue(runner, TestWorker, :error, max_attempts: 1)
    assert {:ok, %Job{state: :failed, errors: [:boom]}} = Runner.await(runner, job.id)
  end

  test "an unexpected return value fails the job", %{runner: runner} do
    {:ok, job} = Runner.enqueue(runner, TestWorker, :odd, max_attempts: 1)

    assert {:ok, %Job{state: :failed, errors: [{:unexpected_return, :what}]}} =
             Runner.await(runner, job.id)
  end

  @tag :capture_log
  test "a raising worker fails only its job and the runner keeps going", %{runner: runner} do
    {:ok, bad} = Runner.enqueue(runner, TestWorker, :raise, max_attempts: 1)

    assert {:ok, %Job{state: :failed, errors: [{:exit, {%RuntimeError{}, _}}]}} =
             Runner.await(runner, bad.id)

    {:ok, good} = Runner.enqueue(runner, TestWorker, :ok_value)
    assert {:ok, %Job{state: :completed}} = Runner.await(runner, good.id)
    assert Process.alive?(runner)
  end

  @tag :capture_log
  test "an exiting worker fails its job with the exit reason", %{runner: runner} do
    {:ok, job} = Runner.enqueue(runner, TestWorker, :exit, max_attempts: 1)

    assert {:ok, %Job{state: :failed, errors: [{:exit, :shutdown_now}]}} =
             Runner.await(runner, job.id)
  end

  describe "retries" do
    # Reports each attempt it is asked about, and retries after `wait` ms.
    defp start_retrying(sup, wait) do
      test = self()

      backoff = fn attempt ->
        send(test, {:backoff, attempt})
        wait
      end

      start_supervised!({Runner, task_supervisor: sup, backoff: backoff}, id: :retrying)
    end

    test "a failing job runs again until it succeeds", %{sup: sup} do
      runner = start_retrying(sup, 0)
      {:ok, job} = Runner.enqueue(runner, TestWorker, {:flaky, :counters.new(1, []), 3})

      assert {:ok, %Job{state: :completed, attempt: 3, errors: [{:run, 2}, {:run, 1}]}} =
               Runner.await(runner, job.id)

      assert_received {:backoff, 1}
      assert_received {:backoff, 2}
      refute_received {:backoff, _}
    end

    test "a job fails for good after max_attempts", %{sup: sup} do
      runner = start_retrying(sup, 0)
      counter = :counters.new(1, [])
      {:ok, job} = Runner.enqueue(runner, TestWorker, {:flaky, counter, 99}, max_attempts: 2)

      assert {:ok, %Job{state: :failed, attempt: 2}} = Runner.await(runner, job.id)
      assert :counters.get(counter, 1) == 2
    end

    @tag :capture_log
    test "crashes are retried too", %{sup: sup} do
      runner = start_retrying(sup, 0)
      {:ok, job} = Runner.enqueue(runner, TestWorker, :exit, max_attempts: 2)

      assert {:ok, %Job{state: :failed, errors: [{:exit, _}, {:exit, _}]}} =
               Runner.await(runner, job.id)
    end

    test "a job waiting to retry doesn't hold up other jobs", %{sup: sup} do
      runner = start_retrying(sup, 60_000)
      {:ok, bad} = Runner.enqueue(runner, TestWorker, :error)
      assert_receive {:backoff, 1}

      {:ok, good} = Runner.enqueue(runner, TestWorker, :ok_value)
      assert {:ok, %Job{state: :completed}} = Runner.await(runner, good.id)
      assert Runner.get(runner, bad.id).state == :retryable
      assert %{retryable: 1, completed: 1} = Runner.counts(runner)
    end

    test "invalid options raise in the caller", %{runner: runner} do
      for opts <- [[max_attempts: 0], [max_attempts: "3"], [schedule_in: -1], [nope: 1]] do
        assert_raise ArgumentError, fn -> Runner.enqueue(runner, TestWorker, :ok_value, opts) end
      end

      assert Process.alive?(runner)
    end
  end

  describe "concurrency limit" do
    defp start_limited(sup, limit) do
      opts = [task_supervisor: sup, limit: limit, backoff: fn _ -> 60_000 end]
      start_supervised!({Runner, opts}, id: :limited)
    end

    test "jobs over the limit wait, and start as slots free up", %{sup: sup} do
      runner = start_limited(sup, 2)
      jobs = for _ <- 1..3, do: elem(Runner.enqueue(runner, TestWorker, {:block, self()}), 1)

      assert_receive {:started, first}
      assert_receive {:started, second}
      assert %{executing: 2, available: 1} = Runner.counts(runner)

      send(first, :go)
      assert_receive {:started, third}
      assert %{executing: 2, available: 0, completed: 1} = Runner.counts(runner)

      Enum.each([second, third], &send(&1, :go))
      for job <- jobs, do: assert({:ok, %Job{state: :completed}} = Runner.await(runner, job.id))
    end

    @tag :capture_log
    test "failed, crashed and retryable jobs give their slot back", %{sup: sup} do
      runner = start_limited(sup, 1)
      {:ok, _} = Runner.enqueue(runner, TestWorker, :error, max_attempts: 1)
      {:ok, _} = Runner.enqueue(runner, TestWorker, :exit, max_attempts: 1)
      {:ok, _} = Runner.enqueue(runner, TestWorker, :error, max_attempts: 2)
      {:ok, last} = Runner.enqueue(runner, TestWorker, :ok_value)

      assert {:ok, %Job{state: :completed}} = Runner.await(runner, last.id)
      assert %{failed: 2, retryable: 1, completed: 1} = Runner.counts(runner)
    end

    test "an invalid limit raises", %{sup: sup} do
      for limit <- [0, "2", nil] do
        assert_raise ArgumentError, fn ->
          Runner.start_link(task_supervisor: sup, limit: limit)
        end
      end
    end
  end

  describe "scheduled jobs" do
    test "a job runs once its delay has passed", %{runner: runner} do
      start = System.monotonic_time(:millisecond)
      {:ok, job} = Runner.enqueue(runner, TestWorker, {:ok, self()}, schedule_in: 30)

      assert job.state == :scheduled
      assert {:ok, %Job{state: :completed, attempt: 1}} = Runner.await(runner, job.id)
      assert System.monotonic_time(:millisecond) - start >= 30
    end

    test "a scheduled job doesn't use a slot", %{sup: sup} do
      runner = start_limited(sup, 1)
      {:ok, later} = Runner.enqueue(runner, TestWorker, :ok_value, schedule_in: 60_000)
      {:ok, now} = Runner.enqueue(runner, TestWorker, :ok_value)

      assert {:ok, %Job{state: :completed}} = Runner.await(runner, now.id)
      assert Runner.get(runner, later.id).state == :scheduled
    end

    test "a job that comes due while the runner is full waits for a slot", %{sup: sup} do
      runner = start_limited(sup, 1)
      {:ok, _} = Runner.enqueue(runner, TestWorker, {:block, self()})
      assert_receive {:started, task}
      {:ok, later} = Runner.enqueue(runner, TestWorker, :ok_value, schedule_in: 60_000)

      # Fire the timer message now rather than waiting for it.
      send(runner, {:release, later.id})
      assert Runner.get(runner, later.id).state == :available

      send(task, :go)
      assert {:ok, %Job{state: :completed}} = Runner.await(runner, later.id)
    end
  end

  test "jobs show as executing while their task runs", %{runner: runner} do
    {:ok, job} = Runner.enqueue(runner, TestWorker, {:block, self()})
    assert_receive {:started, task}

    assert Runner.get(runner, job.id).state == :executing
    assert %{executing: 1, completed: 0} = Runner.counts(runner)

    send(task, :go)
    assert {:ok, %Job{state: :completed}} = Runner.await(runner, job.id)
    assert %{executing: 0, completed: 1} = Runner.counts(runner)
  end

  test "several jobs run at the same time under the task supervisor", %{
    runner: runner,
    sup: sup
  } do
    jobs = for _ <- 1..3, do: elem(Runner.enqueue(runner, TestWorker, {:block, self()}), 1)

    tasks =
      for _ <- 1..3 do
        assert_receive {:started, task}
        task
      end

    assert length(Task.Supervisor.children(sup)) == 3

    Enum.each(tasks, &send(&1, :go))
    for job <- jobs, do: assert({:ok, %Job{state: :completed}} = Runner.await(runner, job.id))
  end

  test "several callers can await the same job", %{runner: runner} do
    {:ok, job} = Runner.enqueue(runner, TestWorker, {:block, self()})
    assert_receive {:started, task}

    waiters = for _ <- 1..2, do: Task.async(fn -> Runner.await(runner, job.id) end)
    wait_for_waiters(runner, job.id, 2)
    send(task, :go)

    for {:ok, done} <- Task.await_many(waiters), do: assert(done.state == :completed)
  end

  test "await on an unknown id returns :not_found", %{runner: runner} do
    assert Runner.await(runner, 999) == {:error, :not_found}
  end

  test "the application starts a named default runner" do
    {:ok, job} = Runner.enqueue(Runner, TestWorker, :ok_value)
    assert {:ok, %Job{state: :completed}} = Runner.await(Runner, job.id)
  end
end
