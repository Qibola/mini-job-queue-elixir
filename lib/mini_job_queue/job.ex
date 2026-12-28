defmodule MiniJobQueue.Job do
  @moduledoc """
  One unit of work: a worker module, its arguments and where it stands.

  A job moves through `:available` (waiting to run), `:executing` (claimed
  by a worker), and then `:completed` or `:failed`. A job that fails with
  attempts left becomes `:retryable` until its backoff has passed, and then
  `:available` again. `errors` holds one reason per failed attempt, newest
  first.
  """

  @default_max_attempts 3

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

  @type state :: :available | :executing | :retryable | :completed | :failed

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

  The only option is `:max_attempts`, how many times the job may run in
  total (default `#{@default_max_attempts}`). Raises `ArgumentError` for
  anything invalid.
  """
  @spec validate_opts!(keyword()) :: keyword()
  def validate_opts!(opts) do
    opts = Keyword.validate!(opts, max_attempts: @default_max_attempts)
    max = opts[:max_attempts]

    unless is_integer(max) and max > 0 do
      raise ArgumentError, ":max_attempts must be a positive integer, got: #{inspect(max)}"
    end

    opts
  end
end
