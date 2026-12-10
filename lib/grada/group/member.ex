# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Group.Member do
  @moduledoc """
  Behaviour for processes managed by `Grada.Group.Coordinator`.

  Mirrors brod's `brod_group_member` callbacks:

  1. Coordinator joins the group and receives assignments
  2. `assignments_received/4` — start consuming assigned partitions
  3. Before rebalance, `assignments_revoked/1` — stop consuming
  """

  @typedoc "The id the group coordinator gave this member."
  @type member_id :: String.t()
  @typedoc "The group generation, one more after every rebalance."
  @type generation_id :: integer()
  @typedoc "An assigned partition (`begin_offset` is always `:undefined`)."
  @type assignment :: %{
          topic: String.t(),
          partition: non_neg_integer(),
          begin_offset: integer() | :undefined
        }

  @doc """
  Called when the member receives a new partition assignment after Join/Sync.

  The member should start consumers for the assigned topic-partitions.
  """
  @callback assignments_received(
              member_pid :: pid(),
              member_id(),
              generation_id(),
              assignments :: [assignment()]
            ) :: :ok

  @doc """
  Called before rebalance / leave. The member must stop consuming all
  previously assigned partitions (and may finish in-flight work first).
  """
  @callback assignments_revoked(member_pid :: pid()) :: :ok

  @doc """
  Registers the calling external `Grada.Group.Member` process for `service_id`
  and `group_id` so it is included in `Grada.status/1`.
  """
  @spec register(Grada.service_id(), String.t()) :: :ok
  def register(service_id, group_id) when is_atom(service_id) do
    unless self() in get_all(service_id) do
      _ = Grada.Util.cache_store({__MODULE__, service_id}, to_string(group_id))
    end

    :ok
  end

  @doc false
  @spec get_all(Grada.service_id()) :: [pid()]
  def get_all(service_id) do
    for({pid, _group_id} <- Grada.Util.cache_values({__MODULE__, service_id}), do: pid)
    |> Enum.uniq()
  end
end
