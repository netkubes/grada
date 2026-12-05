# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.ConsumerRecord do
  @moduledoc """
  A record received by a consumer (Java `ConsumerRecord`), passed to
  `c:Grada.handle_record/1`.

  * `topic`, `partition` and `offset` — where it is
  * `timestamp` — milliseconds since the epoch, set by the producer or by
    the broker (`message.timestamp.type` of the topic)
  * `key` and `value` — binaries, `nil` for null fields
  * `headers` — `[{key, value}]` in the order they were sent; header
    values may be `nil`
  * `attributes` — the raw batch attributes (compression codec, timestamp
    type, transactional and control bits)

  ## Examples

      def handle_record(%Grada.ConsumerRecord{topic: "orders", key: id, value: json}) do
        Orders.process(id, Jason.decode!(json))
        :ok
      end
  """

  @typedoc "A record received by a consumer."
  @type t :: %__MODULE__{
          topic: Grada.topic(),
          partition: Grada.partition(),
          offset: Grada.offset(),
          timestamp: Grada.timestamp() | nil,
          key: binary | nil,
          value: binary | nil,
          headers: [{binary, binary | nil}],
          attributes: non_neg_integer
        }

  defstruct [:topic, :partition, :offset, :timestamp, :key, :value, headers: [], attributes: 0]
end
