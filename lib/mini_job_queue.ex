defmodule MiniJobQueue do
  @moduledoc """
  A small job queue with retries and backoff, built from scratch.

  `MiniJobQueue.Queue` is a pure in-memory queue of `MiniJobQueue.Job`
  structs. `MiniJobQueue.Runner` owns a queue and runs each job in a
  supervised task, using a module that implements `MiniJobQueue.Worker`.
  Retries and backoff come in later roadmap steps.
  """
end
