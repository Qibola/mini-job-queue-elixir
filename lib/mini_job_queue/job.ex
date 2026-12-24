defmodule MiniJobQueue.Job do
  @moduledoc """
  One unit of work: a worker module, its arguments and where it stands.

  A job moves through `:available` (waiting to run), `:executing` (claimed
  by a worker), and then `:completed` or `:failed`.
  """

  @enforce_keys [:id, :worker, :args]
  defstruct [:id, :worker, :args, state: :available, attempt: 0, errors: []]

  @type state :: :available | :executing | :completed | :failed

  @type t :: %__MODULE__{
          id: pos_integer(),
          worker: module(),
          args: term(),
          state: state(),
          attempt: non_neg_integer(),
          errors: [term()]
        }
end
