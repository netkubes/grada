# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.RecordMetadata do
  @moduledoc """
  Metadata of an acknowledged record, as returned by `Grada.send_sync/4`
  (Java `RecordMetadata`).

  * `topic` and `partition` — where the record went, the partition chosen
    by the partitioner when none was given
  * `offset` — its offset, `:unknown` when `acks` is `0`
  * `timestamp` — its timestamp, given in `:timestamp` or the time of
    `send`

  ## Examples

      {:ok, %Grada.RecordMetadata{partition: partition, offset: offset}} =
        MyClient.send_sync("events", "hello", key: "user-1")
  """

  @typedoc "Metadata of an acknowledged record."
  @type t :: %__MODULE__{
          topic: Grada.topic(),
          partition: Grada.partition(),
          offset: Grada.offset() | :unknown,
          timestamp: Grada.timestamp()
        }

  defstruct [:topic, :partition, :offset, :timestamp]
end
