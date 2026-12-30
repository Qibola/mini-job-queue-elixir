defmodule MiniJobQueue.StoreTest do
  use ExUnit.Case, async: true

  alias MiniJobQueue.{Queue, Store}

  @moduletag :tmp_dir

  test "save and load round-trip, creating the directory", %{tmp_dir: dir} do
    path = Path.join(dir, "nested/queue.bin")
    {job, queue} = Queue.enqueue(Queue.new(), TestWorker, %{n: 1}, schedule_in: 5)

    assert Store.save(path, queue, %{job.id => 123}) == :ok
    assert Store.load(path) == {:ok, queue, %{job.id => 123}}
    assert File.ls!(Path.dirname(path)) == ["queue.bin"]
  end

  test "a missing file loads an empty queue", %{tmp_dir: dir} do
    assert Store.load(Path.join(dir, "none.bin")) == {:ok, Queue.new(), %{}}
  end

  test "a file that isn't a snapshot is an error", %{tmp_dir: dir} do
    path = Path.join(dir, "bad.bin")

    for contents <- ["garbage", "", :erlang.term_to_binary({:other, 1})] do
      File.write!(path, contents)
      assert Store.load(path) == {:error, :invalid_snapshot}
    end
  end
end
