defmodule MiniJobQueue.Application do
  @moduledoc """
  Starts a default `Task.Supervisor` and `MiniJobQueue.Runner`.

  The runner is registered as `MiniJobQueue.Runner`, so callers can write
  `MiniJobQueue.Runner.enqueue(MiniJobQueue.Runner, MyWorker, args)`.
  The task supervisor starts first, so it is up before the runner uses it. If
  either one crashes both restart, so tasks left over from a crashed runner
  can't overlap with the retries of their own jobs.

  Set `config :mini_job_queue, path: "queue.bin"` to keep the default runner's
  queue on disk.
  """

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {Task.Supervisor, name: MiniJobQueue.TaskSupervisor},
      {MiniJobQueue.Runner,
       name: MiniJobQueue.Runner,
       task_supervisor: MiniJobQueue.TaskSupervisor,
       path: Application.get_env(:mini_job_queue, :path)}
    ]

    Supervisor.start_link(children, strategy: :one_for_all, name: MiniJobQueue.Supervisor)
  end
end
