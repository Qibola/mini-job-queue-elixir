defmodule MiniJobQueue.RecoveryTest do
  use ExUnit.Case, async: true

  alias MiniJobQueue.{Job, Runner, Store}

  @moduletag :tmp_dir

  defmodule TestWorker do
    @behaviour MiniJobQueue.Worker

    @impl true
    def perform({:block, pid, name}) do
      send(pid, {:started, name, self()})

      receive do
        :go -> :ok
      end
    end

    def perform(:ok), do: :ok
    def perform(:error), do: {:error, :boom}
  end

  setup %{tmp_dir: dir} do
    %{path: Path.join(dir, "queue.bin")}
  end

  # Starts a runner on `path` with its own task supervisor.
  defp start(path, opts \\ []) do
    sup = start_supervised!({Task.Supervisor, []})
    opts = Keyword.merge([task_supervisor: sup, path: path, backoff: fn _ -> 0 end], opts)
    start_supervised!({Runner, opts})
  end

  # Stops both, killing any running tasks, then starts a runner on the same file.
  defp restart(path, opts \\ []) do
    stop()
    start(path, opts)
  end

  defp stop do
    :ok = stop_supervised(Runner)
    :ok = stop_supervised(Task.Supervisor)
  end

  test "finished jobs and the id counter survive a restart", %{path: path} do
    runner = start(path)
    {:ok, job} = Runner.enqueue(runner, TestWorker, :ok)
    {:ok, done} = Runner.await(runner, job.id)

    runner = restart(path)
    assert Runner.get(runner, job.id) == done
    assert {:ok, %Job{id: 2}} = Runner.enqueue(runner, TestWorker, :ok)
  end

  test "waiting jobs keep their order, behind the interrupted job's backoff", %{path: path} do
    runner = start(path, limit: 1)

    for name <- [:a, :b, :c] do
      {:ok, _} = Runner.enqueue(runner, TestWorker, {:block, self(), name})
    end

    assert_receive {:started, :a, _}

    # The long backoff keeps :a out of the line while :b and :c run.
    runner = restart(path, limit: 1, backoff: fn _ -> 60_000 end)
    assert_receive {:started, :b, task}
    assert %Job{state: :retryable, attempt: 1, errors: [:interrupted]} = Runner.get(runner, 1)
    send(task, :go)
    assert_receive {:started, :c, _}
  end

  test "an interrupted job with attempts left runs again", %{path: path} do
    runner = start(path)
    {:ok, job} = Runner.enqueue(runner, TestWorker, {:block, self(), :a})
    assert_receive {:started, :a, _}

    runner = restart(path)
    assert_receive {:started, :a, task}
    send(task, :go)

    assert {:ok, %Job{state: :completed, attempt: 2, errors: [:interrupted]}} =
             Runner.await(runner, job.id)
  end

  test "an interrupted job with no attempts left fails", %{path: path} do
    runner = start(path)
    {:ok, job} = Runner.enqueue(runner, TestWorker, {:block, self(), :a}, max_attempts: 1)
    assert_receive {:started, :a, _}

    runner = restart(path)

    assert {:ok, %Job{state: :failed, attempt: 1, errors: [:interrupted]}} =
             Runner.await(runner, job.id)

    refute_received {:started, :a, _}
  end

  test "a claimed job is saved as executing before its task runs", %{path: path} do
    runner = start(path)
    {:ok, job} = Runner.enqueue(runner, TestWorker, {:block, self(), :a})
    assert_receive {:started, :a, _}

    {:ok, queue, _due} = Store.load(path)
    assert %Job{state: :executing, attempt: 1} = MiniJobQueue.Queue.get(queue, job.id)
  end

  test "scheduled and retryable jobs keep their due time", %{path: path} do
    runner = start(path, backoff: fn _ -> 60_000 end)
    {:ok, later} = Runner.enqueue(runner, TestWorker, :ok, schedule_in: 60_000)
    {:ok, retry} = Runner.enqueue(runner, TestWorker, :error)
    wait_for_state(runner, retry.id, :retryable)
    {:ok, _, due} = Store.load(path)

    runner = restart(path)
    assert %{scheduled: 1, retryable: 1} = Runner.counts(runner)
    assert {:ok, _, ^due} = Store.load(path)
    assert Map.keys(due) == [later.id, retry.id]
  end

  test "a job that came due while the runner was down runs at once", %{path: path} do
    runner = start(path)
    {:ok, job} = Runner.enqueue(runner, TestWorker, :ok, schedule_in: 60_000)
    stop()

    # Pretend the delay passed while nothing was running.
    {:ok, queue, due} = Store.load(path)
    :ok = Store.save(path, queue, Map.update!(due, job.id, &(&1 - 120_000)))

    runner = start(path)
    assert {:ok, %Job{state: :completed}} = Runner.await(runner, job.id)
    assert {:ok, _, due} = Store.load(path)
    assert due == %{}
  end

  test "a runner won't start on a bad file, and leaves it alone", %{path: path} do
    File.write!(path, "garbage")
    Process.flag(:trap_exit, true)
    sup = start_supervised!({Task.Supervisor, []})

    assert Runner.start_link(task_supervisor: sup, path: path) ==
             {:error, {:load_failed, path, :invalid_snapshot}}

    assert File.read!(path) == "garbage"
  end

  # Polls, because await/3 only returns once a job is done for good.
  defp wait_for_state(runner, id, state) do
    unless Runner.get(runner, id).state == state, do: wait_for_state(runner, id, state)
  end
end
