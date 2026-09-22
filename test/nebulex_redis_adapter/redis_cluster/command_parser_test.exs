defmodule NebulexRedisAdapter.RedisCluster.CommandParserTest do
  use ExUnit.Case, async: true

  alias NebulexRedisAdapter.RedisCluster.{CommandParser, CommandSpec}

  test "EVAL routes by its first declared key and preserves the command" do
    command = ["EVAL", "return {KEYS[1], ARGV[1]}", "1", "{job}:waiter", "token"]

    assert CommandParser.command_spec(command, []) ==
             %CommandSpec{index: 0, key: "{job}:waiter", command: command}
  end

  test "EVAL accepts integer numkeys and a pipeline index" do
    command = ["EVAL", "return KEYS", 2, "{job}:a", "{job}:b", "arg"]

    assert CommandParser.command_spec(command, index: 7, source: :pipeline) ==
             %CommandSpec{index: 7, key: "{job}:a", command: command}
  end

  test "lowercase eval is supported without rewriting the command" do
    command = ["eval", "return KEYS[1]", "1", "key"]
    assert %CommandSpec{command: ^command, key: "key"} = CommandParser.command_spec(command, [])
  end

  test "a multi-key script remains one command even when keys have different slots" do
    command = ["EVAL", "return KEYS", 2, "{a}:key", "{b}:key"]

    assert %CommandSpec{key: "{a}:key", command: ^command, commands: nil} =
             CommandParser.command_spec(command, [])
  end

  test "zero-key EVAL routes without using the script or ARGV as a key" do
    for count <- [0, "0"], args <- [[], ["argument", "another-argument"]] do
      command = ["EVAL", "return ARGV", count | args]
      assert %CommandSpec{key: "", command: ^command} = CommandParser.command_spec(command, [])
    end
  end

  test "pipelines preserve EVAL boundaries and result indexes" do
    commands = [
      ["SET", "{job}:a", "value"],
      ["EVAL", "return KEYS", "2", "{job}:a", "{job}:b"],
      ["EVAL", "return ARGV[1]", 0, "argument"],
      ["GET", "{job}:b"]
    ]

    assert CommandParser.pipline_spec(commands) == [
             %CommandSpec{index: 0, command: Enum.at(commands, 0), key: "{job}:a"},
             %CommandSpec{index: 1, command: Enum.at(commands, 1), key: "{job}:a"},
             %CommandSpec{index: 2, command: Enum.at(commands, 2), key: ""},
             %CommandSpec{index: 3, command: Enum.at(commands, 3), key: "{job}:b"}
           ]
  end

  test "invalid numkeys fails before routing" do
    for count <- [-1, "-1", "", "one", "1.0", "1tail", nil, 1.5] do
      assert_raise ArgumentError, ~r/EVAL numkeys must be a non-negative integer/, fn ->
        CommandParser.command_spec(["EVAL", "return 1", count, "key"], [])
      end
    end
  end

  test "numkeys cannot exceed the remaining arguments" do
    for command <- [["EVAL", "return 1", 1], ["EVAL", "return 1", "2", "key"]] do
      assert_raise ArgumentError, ~r/EVAL numkeys exceeds the number of remaining arguments/, fn ->
        CommandParser.command_spec(command, [])
      end
    end
  end

  test "EVAL requires a script and numkeys" do
    for command <- [["EVAL"], ["eval", "return 1"]] do
      assert_raise ArgumentError, ~r/EVAL requires a script and numkeys/, fn ->
        CommandParser.command_spec(command, [])
      end
    end
  end

  test "EVALSHA remains unsupported" do
    assert_raise ArgumentError, ~r/Command not supported/, fn ->
      CommandParser.command_spec(["EVALSHA", "sha", 0], [])
    end
  end
end
