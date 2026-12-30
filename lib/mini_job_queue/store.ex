defmodule MiniJobQueue.Store do
  @moduledoc """
  Saves a runner's queue to a file and loads it back.

  A snapshot holds the whole queue plus the time each scheduled or retryable
  job is due. Due times are system time in milliseconds, because monotonic
  time means nothing after the VM restarts.

  The file is written under a temporary name and then renamed over the old
  one, so a crash mid-write never leaves a half-written snapshot behind. It
  isn't synced to disk, so a power cut can still lose the latest changes. Only
  load snapshots you wrote yourself: decoding can create atoms.
  """

  alias MiniJobQueue.Queue

  @version 1

  @type due :: %{pos_integer() => integer()}

  @doc "Writes `queue` and `due` to `path`, creating its directory if needed."
  @spec save(Path.t(), Queue.t(), due()) :: :ok | {:error, File.posix()}
  def save(path, queue, due) do
    tmp = path <> ".tmp"
    binary = :erlang.term_to_binary({:mini_job_queue, @version, queue, due})

    with :ok <- File.mkdir_p(Path.dirname(path)),
         :ok <- File.write(tmp, binary) do
      File.rename(tmp, path)
    end
  end

  @doc """
  Reads the snapshot at `path`. A missing file gives an empty queue.

  Returns `{:error, reason}` if the file can't be read or isn't a snapshot.
  """
  @spec load(Path.t()) ::
          {:ok, Queue.t(), due()} | {:error, File.posix() | :invalid_snapshot}
  def load(path) do
    case File.read(path) do
      {:ok, binary} -> decode(binary)
      {:error, :enoent} -> {:ok, Queue.new(), %{}}
      error -> error
    end
  end

  defp decode(binary) do
    case :erlang.binary_to_term(binary) do
      {:mini_job_queue, @version, queue, due} -> {:ok, queue, due}
      _ -> {:error, :invalid_snapshot}
    end
  rescue
    ArgumentError -> {:error, :invalid_snapshot}
  end
end
