defmodule MiniJobQueue.Job do
  @moduledoc """
  One unit of work: a worker module, its arguments and where it stands.

  A job moves through `:available` (waiting to run), `:executing` (claimed
  by a worker), and then `:completed` or `:failed`. A job that fails with
  attempts left becomes `:retryable` until its backoff has passed, and then
  `:available` again. A job enqueued with a delay starts out `:scheduled` and
  becomes `:available` when the delay has passed. `errors` holds one
  reason per failed attempt, newest first.
  """

  @default_max_attempts 3

  # The longest timer Process.send_after/3 accepts, about 49 days.
  @max_schedule_in 4_294_967_295

  @enforce_keys [:id, :worker, :args]
  defstruct [
    :id,
    :worker,
    :args,
    state: :available,
    attempt: 0,
    max_attempts: @default_max_attempts,
    errors: []
  ]

  @type state :: :scheduled | :available | :executing | :retryable | :completed | :failed

  @type t :: %__MODULE__{
          id: pos_integer(),
          worker: module(),
          args: term(),
          state: state(),
          attempt: non_neg_integer(),
          max_attempts: pos_integer(),
          errors: [term()]
        }

  @doc """
  Checks the options for a new job and fills in defaults.

  Options:

    * `:max_attempts` - how many times the job may run in total (default
      `#{@default_max_attempts}`)
    * `:schedule_in` - how many milliseconds to wait before the job may run
      (default `0`, at most `#{@max_schedule_in}`, about 49 days)

  Raises `ArgumentError` for anything invalid.
  """
  @spec validate_opts!(keyword()) :: keyword()
  def validate_opts!(opts) do
    opts = Keyword.validate!(opts, max_attempts: @default_max_attempts, schedule_in: 0)
    max = opts[:max_attempts]
    delay = opts[:schedule_in]

    unless is_integer(max) and max > 0 do
      raise ArgumentError, ":max_attempts must be a positive integer, got: #{inspect(max)}"
    end

    unless is_integer(delay) and delay in 0..@max_schedule_in do
      raise ArgumentError,
            ":schedule_in must be an integer from 0 to #{@max_schedule_in}, got: #{inspect(delay)}"
    end

    opts
  end
end
