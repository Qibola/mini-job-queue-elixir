defmodule MiniJobQueue do
  @moduledoc """
  A small job queue with retries and backoff, built from scratch.

  So far it has `MiniJobQueue.Queue`, a pure in-memory queue of
  `MiniJobQueue.Job` structs. Processes, workers and retries come in later
  roadmap steps.
  """
end
