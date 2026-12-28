defmodule MiniJobQueue.BackoffTest do
  use ExUnit.Case, async: true
  doctest MiniJobQueue.Backoff

  alias MiniJobQueue.Backoff

  test "exponential doubles from :base and stops at :max" do
    waits = Enum.map(1..5, &Backoff.exponential(&1, base: 10, max: 50))
    assert waits == [10, 20, 40, 50, 50]
  end

  test "delay stays between half of the exponential wait and all of it" do
    for attempt <- 1..8, _ <- 1..50 do
      full = Backoff.exponential(attempt)
      assert Backoff.delay(attempt) in div(full, 2)..full
    end
  end

  test "delay handles a zero base" do
    assert Backoff.delay(1, base: 0) == 0
  end
end
