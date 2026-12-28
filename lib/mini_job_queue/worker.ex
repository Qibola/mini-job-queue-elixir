defmodule MiniJobQueue.Worker do
  @moduledoc """
  The behaviour a job's worker module implements.

  `perform/1` gets the job's args. Returning `:ok` or `{:ok, value}` marks
  the job completed; returning `{:error, reason}`, returning anything else,
  raising or exiting fails the attempt. A failed job is retried until it runs
  out of attempts, so `perform/1` should be safe to run more than once.

      defmodule SendEmail do
        @behaviour MiniJobQueue.Worker

        @impl true
        def perform(%{to: to}), do: Mailer.deliver(to)
      end
  """

  @callback perform(args :: term()) :: :ok | {:ok, term()} | {:error, term()}
end
