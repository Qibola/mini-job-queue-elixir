defmodule MiniJobQueue.Backoff do
  @moduledoc """
  Works out how long to wait before retrying a failed job.

  The wait doubles after each attempt, up to a cap. `delay/2` then adds
  jitter, so jobs that failed together don't all retry at the same moment.
  """

  @base 1_000
  @max 60_000

  @doc """
  Returns the wait in milliseconds after failed attempt number `attempt`.

  Options:

    * `:base` - the wait after the first attempt (default `#{@base}`)
    * `:max` - the longest wait (default `#{@max}`)

      iex> Enum.map(1..4, &MiniJobQueue.Backoff.exponential/1)
      [1000, 2000, 4000, 8000]
      iex> MiniJobQueue.Backoff.exponential(50)
      60000
  """
  @spec exponential(pos_integer(), keyword()) :: non_neg_integer()
  def exponential(attempt, opts \\ []) when is_integer(attempt) and attempt > 0 do
    base = Keyword.get(opts, :base, @base)
    max = Keyword.get(opts, :max, @max)

    # The exponent is capped so a huge attempt number can't build a huge integer.
    min(base * Integer.pow(2, min(attempt - 1, 30)), max)
  end

  @doc """
  Returns `exponential/2` with jitter: a random wait between half of it and
  all of it. Takes the same options.
  """
  @spec delay(pos_integer(), keyword()) :: non_neg_integer()
  def delay(attempt, opts \\ []) do
    full = exponential(attempt, opts)
    half = div(full, 2)
    half + :rand.uniform(full - half + 1) - 1
  end
end
