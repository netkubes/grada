# Copyright 2021-2026 NetKubes
# SPDX-License-Identifier: Apache-2.0

defmodule Grada.Group.Assignor do
  @moduledoc """
  Partition assignors for consumer groups, as the Java client's (protocol
  names `"range"`, `"roundrobin"` and `"cooperative-sticky"`), so Grada and
  Java consumers can share a group: the coordinator picks the first strategy
  every member lists (`partition_assignment_strategy`), and the group leader
  runs it.

  Invoked only by the group **leader** inside `Grada.Group.Coordinator`
  after JoinGroup. Range and round-robin assign from scratch (eager
  rebalance); cooperative-sticky keeps each member's partitions where it can
  and moves as few as balance needs, in two rounds (KIP-429): a partition
  changing owner is left out until its old owner has given it up.
  """

  @strategies ["range", "roundrobin", "cooperative-sticky"]

  @doc """
  The strategies Grada implements, by their Java protocol names.

  ## Examples

      iex> Grada.Group.Assignor.strategies()
      ["range", "roundrobin", "cooperative-sticky"]
  """
  @spec strategies() :: [String.t()]
  def strategies(), do: @strategies

  @doc """
  Assigns partitions with `strategy`.

  * `subscriptions` — `[{member_id, [topic]}]`, or `[{member_id, [topic],
    owned, generation}]` with the partitions each member owns
    (`[{topic, [partition]}]`) and the generation it owned them in
  * `partitions` — `%{topic => partition count}`

  Returns `%{member_id => [{topic, [partition]}]}`, with every member
  present.
  """
  @typedoc "A member subscription: `{member_id, topics}` or `{member_id, topics, owned, generation}`."
  @type subscription ::
          {String.t(), [String.t()]}
          | {String.t(), [String.t()], [{String.t(), [non_neg_integer]}], integer}

  @spec assign(String.t(), [subscription], %{String.t() => non_neg_integer}) ::
          %{String.t() => [{String.t(), [non_neg_integer]}]}
  def assign("cooperative-sticky", subscriptions, partitions),
    do: cooperative_sticky(subscriptions, partitions)

  def assign(strategy, subscriptions, partitions) do
    subscriptions = for s <- subscriptions, do: {elem(s, 0), elem(s, 1)}

    case strategy do
      "range" -> range(subscriptions, partitions)
      "roundrobin" -> round_robin(subscriptions, partitions)
    end
  end

  # Java CooperativeStickyAssignor, simply: every member keeps what it owns
  # (on conflicting claims, the highest generation wins), the rest goes to
  # the least loaded subscribers, then partitions move from the most to the
  # least loaded until no two members differ by more than one. A partition
  # whose owner changes is not assigned this round.
  defp cooperative_sticky(subscriptions, partitions) do
    members =
      for s <- subscriptions do
        {id, topics, owned, generation} =
          case s do
            {id, topics} -> {id, topics, [], -1}
            {id, topics, owned, generation} -> {id, topics, owned, generation}
          end

        %{
          id: id,
          topics: MapSet.new(topics),
          owned: for({t, ps} <- owned, p <- ps, do: {t, p}),
          gen: generation
        }
      end

    topics = Map.new(members, &{&1.id, &1.topics})
    subscribed? = fn id, {topic, _} -> MapSet.member?(topics[id], topic) end

    tps =
      for {topic, n} <- Enum.sort(partitions),
          Enum.any?(members, &MapSet.member?(&1.topics, topic)),
          p <- 0..(n - 1)//1,
          do: {topic, p}

    exists = MapSet.new(tps)

    # Every current owner, subscribed to the topic or not (the newest
    # generation's claim wins): a partition changing owner is withheld this
    # round, as Java, even when its owner no longer subscribes to it
    current =
      members
      |> Enum.sort_by(&{-&1.gen, &1.id})
      |> Enum.reduce(%{}, fn m, acc ->
        Enum.reduce(m.owned, acc, fn tp, acc ->
          if MapSet.member?(exists, tp) and not Map.has_key?(acc, tp),
            do: Map.put(acc, tp, m.id),
            else: acc
        end)
      end)

    # the owners that keep their partitions (stickiness)
    previous = Map.filter(current, fn {tp, id} -> subscribed?.(id, tp) end)

    ids = members |> Enum.map(& &1.id) |> Enum.sort()

    owners =
      Enum.reduce(tps, previous, fn tp, owners ->
        if Map.has_key?(owners, tp) do
          owners
        else
          case least_loaded(ids, owners, &subscribed?.(&1, tp)) do
            nil -> owners
            id -> Map.put(owners, tp, id)
          end
        end
      end)
      |> balance(ids, previous, subscribed?)

    assigned = for {tp, id} <- owners, Map.get(current, tp, id) == id, do: {id, tp}
    group(for(id <- ids, do: {id, []}), assigned)
  end

  defp least_loaded(ids, owners, eligible?) do
    counts = Enum.frequencies(Map.values(owners))
    ids |> Enum.filter(eligible?) |> Enum.min_by(&Map.get(counts, &1, 0), fn -> nil end)
  end

  # Moves a partition from the most loaded member to a subscriber with at
  # least two fewer, preferring one it did not own before, until none can move
  defp balance(owners, ids, previous, subscribed?) do
    counts = Map.merge(Map.new(ids, &{&1, 0}), Enum.frequencies(Map.values(owners)))

    move =
      counts
      |> Enum.sort_by(fn {id, c} -> {-c, id} end)
      |> Enum.find_value(fn {from, c} ->
        candidates =
          for {tp, ^from} <- owners do
            to =
              ids
              |> Enum.filter(&(&1 != from and subscribed?.(&1, tp) and counts[&1] <= c - 2))
              |> Enum.min_by(&{counts[&1], &1}, fn -> nil end)

            {tp, to}
          end
          |> Enum.filter(fn {_tp, to} -> to != nil end)
          |> Enum.sort_by(fn {tp, _} -> {Map.get(previous, tp) == from, tp} end)

        List.first(candidates)
      end)

    case move do
      nil -> owners
      {tp, to} -> balance(Map.put(owners, tp, to), ids, previous, subscribed?)
    end
  end

  # Java RangeAssignor: for each topic, its members sorted by id get
  # consecutive ranges, the first `n mod members` one partition more
  defp range(subscriptions, partitions) do
    assigned =
      for {topic, n} <- Enum.sort(partitions),
          members = subscribers(subscriptions, topic),
          members != [],
          {member, i} <- Enum.with_index(members),
          per = div(n, length(members)),
          extra = rem(n, length(members)),
          start = i * per + min(i, extra),
          count = per + if(i < extra, do: 1, else: 0),
          p <- Enum.take(start..(n - 1)//1, count),
          do: {member, {topic, p}}

    group(subscriptions, assigned)
  end

  # Java RoundRobinAssignor: every topic-partition in order, to the members
  # sorted by id in turn, skipping those not subscribed to its topic
  defp round_robin(subscriptions, partitions) do
    members = subscriptions |> Enum.map(&elem(&1, 0)) |> Enum.sort()
    topics = Map.new(subscriptions, fn {member, ts} -> {member, MapSet.new(ts)} end)

    tps = for {topic, n} <- Enum.sort(partitions), p <- 0..(n - 1)//1, do: {topic, p}

    {assigned, _} =
      Enum.flat_map_reduce(tps, members, fn {topic, _} = tp, ring ->
        case next_subscriber(ring, topic, topics, length(ring)) do
          {member, ring} -> {[{member, tp}], ring}
          nil -> {[], ring}
        end
      end)

    group(subscriptions, assigned)
  end

  defp next_subscriber(_ring, _topic, _topics, 0), do: nil

  defp next_subscriber([member | rest], topic, topics, tries) do
    if MapSet.member?(topics[member], topic),
      do: {member, rest ++ [member]},
      else: next_subscriber(rest ++ [member], topic, topics, tries - 1)
  end

  defp subscribers(subscriptions, topic),
    do: for({member, ts} <- subscriptions, topic in ts, do: member) |> Enum.sort()

  # %{member => [{topic, [partition]}]}, topics and partitions sorted
  defp group(subscriptions, assigned) do
    empty = Map.new(subscriptions, fn {member, _} -> {member, []} end)

    assigned
    |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
    |> Enum.reduce(empty, fn {member, tps}, acc ->
      grouped =
        tps
        |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
        |> Enum.map(fn {t, ps} -> {t, Enum.sort(ps)} end)
        |> Enum.sort()

      Map.put(acc, member, grouped)
    end)
  end
end
