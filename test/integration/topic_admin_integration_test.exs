defmodule Grada.IntegrationAdminClient do
  use Grada
end

defmodule Grada.TopicAdminIntegrationTest do
  # See compression_integration_test.exs for how to start the broker
  use ExUnit.Case, async: false

  @moduletag :integration
  @moduletag :capture_log

  alias Grada.IntegrationAdminClient, as: Client

  setup_all do
    start_supervised!({Client, bootstrap_servers: ["localhost:19092"]})
    wait_ready(50)
  end

  test "a created topic can be used right away" do
    topic = "grada-admin-#{System.os_time(:millisecond)}"
    assert :ok = Client.create_topic(topic, num_partitions: 3)

    # served from the service cache, no explicit update_metadata
    assert {:ok, [0, 1, 2]} = Client.partitions_for(topic)

    assert {:ok, %Grada.RecordMetadata{offset: 0}} =
             Client.send_sync(topic, "hello", partition: 2)

    assert {:ok, [{0, nil, "hello", _}]} = Client.fetch(topic, 2, 0)
  end

  describe "Grada.Admin" do
    alias Grada.Admin

    test "topic configs: describe and change" do
      topic = "grada-cfg-#{System.os_time(:millisecond)}"
      :ok = Client.create_topic(topic, num_partitions: 1)

      assert {:ok, %{"retention.ms" => %{source: :default_config}}} =
               Admin.describe_configs(Client, {:topic, topic}, ["retention.ms"])

      assert :ok =
               Admin.incremental_alter_configs(Client, {:topic, topic}, [
                 {"retention.ms", :set, "60000"}
               ])

      # brokers apply config changes asynchronously (KRaft metadata)
      wait(fn ->
        match?(
          {:ok, %{"retention.ms" => %{value: "60000", source: :dynamic_topic_config}}},
          Admin.describe_configs(Client, {:topic, topic}, ["retention.ms"])
        )
      end)

      assert :ok =
               Admin.incremental_alter_configs(Client, {:topic, topic}, [
                 {"retention.ms", :delete}
               ])

      wait(fn ->
        match?(
          {:ok, %{"retention.ms" => %{source: :default_config}}},
          Admin.describe_configs(Client, {:topic, topic})
        )
      end)

      assert {:error, {:invalid_config, _}} =
               Admin.incremental_alter_configs(Client, {:topic, topic}, [
                 {"retention.ms", :set, "x"}
               ])
    end

    test "broker configs" do
      assert {:ok, configs} = Admin.describe_configs(Client, {:broker, 1})
      assert %{"num.partitions" => %{value: _}} = configs
    end

    test "create partitions" do
      topic = "grada-parts-#{System.os_time(:millisecond)}"
      :ok = Client.create_topic(topic, num_partitions: 1)
      assert :ok = Admin.create_partitions(Client, topic, 3)
      wait_partitions(topic, 3, 50)
      assert {:error, {:invalid_partitions, _}} = Admin.create_partitions(Client, topic, 2)
    end

    test "delete records" do
      topic = "grada-delrec-#{System.os_time(:millisecond)}"
      :ok = Client.create_topic(topic, num_partitions: 1)
      for i <- 0..4, do: {:ok, _} = Client.send_sync(topic, "v#{i}", partition: 0)
      assert {:ok, %{0 => 3}} = Admin.delete_records(Client, topic, %{0 => 3})
      assert {:ok, [{3, nil, "v3", _}, {4, nil, "v4", _}]} = Client.fetch(topic, 0, 3)
    end

    test "consumer group offsets: alter, list, delete the group" do
      topic = "grada-cgo-#{System.os_time(:millisecond)}"
      group = "cg-#{topic}"
      :ok = Client.create_topic(topic, num_partitions: 2)

      assert :ok =
               Admin.alter_consumer_group_offsets(Client, group, %{
                 {topic, 0} => 5,
                 {topic, 1} => 7
               })

      assert {:ok, %{{^topic, 0} => 5, {^topic, 1} => 7}} =
               Admin.list_consumer_group_offsets(Client, group)

      assert %{^group => :ok} = Admin.delete_consumer_groups(Client, [group])
      assert {:ok, offsets} = Admin.list_consumer_group_offsets(Client, group)
      assert offsets == %{}
    end
  end

  describe "Grada.Admin: replicas, ACLs and quotas" do
    alias Grada.Admin

    test "log dirs of a broker" do
      topic = "grada-logdirs-#{System.os_time(:millisecond)}"
      :ok = Client.create_topic(topic, num_partitions: 2)
      {:ok, _} = Client.send_sync(topic, "v", partition: 1)

      assert {:ok, %{1 => dirs}} = Admin.describe_log_dirs(Client, [1])

      assert [{_dir, %{replicas: replicas, total_bytes: total, usable_bytes: usable}}] =
               Map.to_list(dirs)

      assert %{{^topic, 0} => %{size: 0, future: false}, {^topic, 1} => %{size: size}} = replicas
      assert size > 0
      # volume sizes from Kafka 3.3 (DescribeLogDirs v4)
      assert total > 0 and usable > 0
    end

    test "elect leaders and partition reassignments" do
      topic = "grada-elect-#{System.os_time(:millisecond)}"
      :ok = Client.create_topic(topic, num_partitions: 2)

      assert {:ok,
              %{
                {^topic, 0} => {:election_not_needed, _},
                {^topic, 1} => {:election_not_needed, _}
              }} =
               Admin.elect_leaders(Client, :preferred, [{topic, 0}, {topic, 1}])

      assert :ok = Admin.alter_partition_reassignments(Client, %{{topic, 0} => [1]})
      wait(fn -> Admin.list_partition_reassignments(Client) == {:ok, %{}} end)
      assert {:ok, %{}} = Admin.list_partition_reassignments(Client, [{topic, 0}])

      assert {:error, {{^topic, 1}, {:no_reassignment_in_progress, _}}} =
               Admin.alter_partition_reassignments(Client, %{{topic, 1} => nil})
    end

    test "ACLs: create, describe and delete (StandardAuthorizer)" do
      topic = "grada-acl-#{System.os_time(:millisecond)}"
      user = "User:grada-#{System.unique_integer([:positive])}"

      read = %{
        resource_type: :topic,
        name: topic,
        pattern_type: :literal,
        principal: user,
        host: "*",
        operation: :read,
        permission_type: :allow
      }

      write = %{read | operation: :write, permission_type: :deny}
      assert :ok = Admin.create_acls(Client, [read, write])

      wait(fn -> match?({:ok, [_, _]}, Admin.describe_acls(Client, %{principal: user})) end)
      assert {:ok, acls} = Admin.describe_acls(Client, %{principal: user})
      assert Enum.sort(acls) == Enum.sort([read, write])
      assert {:ok, [^read]} = Admin.describe_acls(Client, %{principal: user, operation: :read})

      assert {:ok, [^write]} = Admin.delete_acls(Client, [%{principal: user, operation: :write}])
      wait(fn -> Admin.describe_acls(Client, %{principal: user}) == {:ok, [read]} end)
      assert {:ok, [^read]} = Admin.delete_acls(Client, [%{principal: user}])
    end

    test "client quotas: set, describe and remove" do
      user = "grada-q-#{System.unique_integer([:positive])}"
      entity = %{"user" => user, "client-id" => "c1"}

      assert :ok =
               Admin.alter_client_quotas(Client, %{
                 entity => %{"producer_byte_rate" => 1024, "consumer_byte_rate" => 2048}
               })

      wait(fn ->
        match?({:ok, %{^entity => _}}, Admin.describe_client_quotas(Client, [{"user", user}]))
      end)

      assert {:ok,
              %{^entity => %{"producer_byte_rate" => 1024.0, "consumer_byte_rate" => 2048.0}}} =
               Admin.describe_client_quotas(Client, [{"user", user}])

      assert :ok = Admin.alter_client_quotas(Client, %{entity => %{"producer_byte_rate" => nil}})

      wait(fn ->
        Admin.describe_client_quotas(Client, [{"user", user}]) ==
          {:ok, %{entity => %{"consumer_byte_rate" => 2048.0}}}
      end)

      assert {:error, {^entity, {:invalid_request, _}}} =
               Admin.alter_client_quotas(Client, %{entity => %{"no_such_quota" => 1}})
    end
  end

  defp wait(fun, tries \\ 100) do
    cond do
      fun.() -> :ok
      tries == 0 -> flunk("condition not met")
      true -> Process.sleep(100) && wait(fun, tries - 1)
    end
  end

  defp wait_partitions(topic, n, tries) do
    Client.update_metadata()

    case Client.partitions_for(topic) do
      {:ok, ps} when length(ps) == n -> :ok
      _ when tries > 0 -> Process.sleep(100) && wait_partitions(topic, n, tries - 1)
    end
  end

  test "a deleted topic is gone right away" do
    topic = "grada-admin-del-#{System.os_time(:millisecond)}"
    assert :ok = Client.create_topic(topic, num_partitions: 1)
    assert {:ok, [0]} = Client.partitions_for(topic)

    assert :ok = Client.delete_topic(topic)
    assert {:error, :topic_not_found} = Client.partitions_for(topic)
  end

  test "metadata_wait: 0 skips the refresh" do
    topic = "grada-admin-nowait-#{System.os_time(:millisecond)}"
    assert :ok = Client.create_topic(topic, num_partitions: 1, metadata_wait: 0)
    assert {:error, :topic_not_found} = Client.partitions_for(topic)
  end

  defp wait_ready(0), do: flunk("broker not reachable")

  defp wait_ready(tries) do
    case Client.update_metadata() do
      {:ok, _, _} ->
        :ok

      _ ->
        Process.sleep(200)
        wait_ready(tries - 1)
    end
  end
end
