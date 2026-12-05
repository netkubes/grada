defmodule Verifiable.Events do
  @moduledoc """
  Newline-delimited JSON events on stdout, as the Java Verifiable* tools emit
  them for kafkatest (`timestamp` + `name` + event fields).
  """

  @spec emit(String.t(), map) :: :ok
  def emit(name, fields \\ %{}) do
    event = Map.merge(%{"timestamp" => System.os_time(:millisecond), "name" => name}, fields)
    IO.puts(JSON.encode!(event))
  end
end
