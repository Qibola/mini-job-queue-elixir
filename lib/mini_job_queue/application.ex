defmodule MiniJobQueue.Application do
  @moduledoc """
  Starts a default `Task.Supervisor` and `MiniJobQueue.Runner`.

  The runner is registered as `MiniJobQueue.Runner`, so callers can write
  `MiniJobQueue.Runner.enqueue(MiniJobQueue.Runner, MyWorker, args)`.
  The task supervisor starts first, so it is up before the runner uses it.
  """

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {Task.Supervisor, name: MiniJobQueue.TaskSupervisor},
      {MiniJobQueue.Runner,
       name: MiniJobQueue.Runner, task_supervisor: MiniJobQueue.TaskSupervisor}
    ]

    Supervisor.start_link(children, strategy: :rest_for_one, name: MiniJobQueue.Supervisor)
  end
end
