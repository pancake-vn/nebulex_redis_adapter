defmodule NebulexRedisAdapter.EvalTest do
  use ExUnit.Case, async: true

  alias NebulexRedisAdapter.RedisCluster
  alias NebulexRedisAdapter.TestCache.RedisCluster, as: Cache

  setup do
    start_supervised!({Cache, name: __MODULE__})
    # Chờ bootstrap bằng lệnh không đọc/ghi dữ liệu, thay vì FLUSHDB.
    assert Cache.command(["EVAL", "return 1", 0], name: __MODULE__) == {:ok, 1}
    :ok
  end

  # Các script chỉ trả KEYS/ARGV hoặc lỗi; không đọc/ghi dữ liệu, không FLUSHDB.
  test "command routes EVAL to the declared key using the shared pool" do
    key = "{eval-test}:waiter"

    assert Cache.command(["EVAL", "return {KEYS[1], ARGV[1]}", "1", key, "token"],
             name: __MODULE__
           ) == {:ok, [key, "token"]}
  end

  test "command supports lowercase eval and multiple keys in one slot" do
    keys = ["{eval-test}:first", "{eval-test}:second"]

    assert Cache.command(["eval", "return KEYS", 2 | keys], name: __MODULE__) == {:ok, keys}
  end

  test "command supports zero keys without treating ARGV as a routing key" do
    assert Cache.command(["EVAL", "return 1", 0], name: __MODULE__) == {:ok, 1}

    assert Cache.command(["EVAL", "return ARGV[1]", "0", "argument"], name: __MODULE__) ==
             {:ok, "argument"}
  end

  test "command preserves Redis CROSSSLOT errors instead of splitting the script" do
    first = "{eval-a}:key"
    second = "{eval-b}:key"
    assert RedisCluster.hash_slot(first) != RedisCluster.hash_slot(second)

    assert {:error, %Redix.Error{message: message}} =
             Cache.command(["EVAL", "return KEYS", 2, first, second], name: __MODULE__)

    assert message =~ "CROSSSLOT"
  end

  test "pipeline preserves EVAL boundaries and response order across shards" do
    commands = [
      ["EVAL", "return KEYS", 2, "{eval-test}:first", "{eval-test}:second"],
      ["EVAL", "return ARGV[1]", "0", "argument"],
      ["eval", "return KEYS[1]", "1", "{eval-other}:key"]
    ]

    assert Cache.pipeline(commands, name: __MODULE__) ==
             {:ok, [["{eval-test}:first", "{eval-test}:second"], "argument", "{eval-other}:key"]}
  end

  test "command and pipeline preserve Lua errors" do
    command = ["EVAL", "return redis.error_reply('eval-test-error')", 0]
    assert {:error, %Redix.Error{message: "ERR eval-test-error"}} =
             Cache.command(command, name: __MODULE__)

    assert {:ok, [%Redix.Error{message: "ERR eval-test-error"}, 1]} =
             Cache.pipeline([command, ["EVAL", "return 1", 0]], name: __MODULE__)
  end
end
