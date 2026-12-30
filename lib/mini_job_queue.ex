defmodule MiniJobQueue do
  @moduledoc """
  A small job queue with retries and backoff, built from scratch.

  `MiniJobQueue.Queue` is a pure in-memory queue of `MiniJobQueue.Job`
  structs. `MiniJobQueue.Runner` owns a queue and runs each job in a
  supervised task, using a module that implements `MiniJobQueue.Worker`.
  Failed jobs are retried after a wait set by `MiniJobQueue.Backoff`. A
  runner limits how many jobs run at once, and jobs can be scheduled to start
  after a delay. `MiniJobQueue.Store` keeps a runner's queue on disk, so its
  jobs survive a restart.
  """
end
