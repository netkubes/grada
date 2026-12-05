defmodule HelloKafka.Inbox do
  @moduledoc "The greetings received, in the order they arrived."
  use Agent

  def start_link(_opts), do: Agent.start_link(fn -> [] end, name: __MODULE__)

  def add(greeting), do: Agent.update(__MODULE__, &[greeting | &1])

  def all, do: Agent.get(__MODULE__, &Enum.reverse/1)
end
