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
    {:ok, job} = Runner.enqueue(runner, TestWorker, :error)
    assert {:ok, %Job{state: :failed, errors: [:boom]}} = Runner.await(runner, job.id)
  end

  test "an unexpected return value fails the job", %{runner: runner} do
    {:ok, job} = Runner.enqueue(runner, TestWorker, :odd)

    assert {:ok, %Job{state: :failed, errors: [{:unexpected_return, :what}]}} =
             Runner.await(runner, job.id)
  end

  @tag :capture_log
  test "a raising worker fails only its job and the runner keeps going", %{runner: runner} do
    {:ok, bad} = Runner.enqueue(runner, TestWorker, :raise)

    assert {:ok, %Job{state: :failed, errors: [{:exit, {%RuntimeError{}, _}}]}} =
             Runner.await(runner, bad.id)

    {:ok, good} = Runner.enqueue(runner, TestWorker, :ok_value)
    assert {:ok, %Job{state: :completed}} = Runner.await(runner, good.id)
    assert Process.alive?(runner)
  end

  @tag :capture_log
  test "an exiting worker fails its job with the exit reason", %{runner: runner} do
    {:ok, job} = Runner.enqueue(runner, TestWorker, :exit)

    assert {:ok, %Job{state: :failed, errors: [{:exit, :shutdown_now}]}} =
             Runner.await(runner, job.id)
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
