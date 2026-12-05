defmodule Grada.ProtocolVersionsTest do
  use ExUnit.Case, async: true

  import Grada.Requests

  describe "supported versions" do
    test "within what Kafka 4.x accepts (KIP-896)" do
      assert {3, _} = supported_api_vsns(:PRODUCE)
      assert {4, _} = supported_api_vsns(:FETCH)
      assert {1, _} = supported_api_vsns(:LIST_OFFSETS)
    end

    test "offsets are committed in Kafka, never ZooKeeper (v0)" do
      assert {2, _} = supported_api_vsns(:OFFSET_COMMIT)
      assert {1, _} = supported_api_vsns(:OFFSET_FETCH)
    end
  end

  describe "OffsetCommit v2" do
    test "carries generation, member id and default retention" do
      req =
        req_offset_commit(
          group: "g",
          generation: 7,
          member: "m-1",
          topics: [
            req_offset_commit_topic(
              name: "t",
              partitions: [req_offset_commit_partition(partition: 2, offset: 42, metadata: "x")]
            )
          ]
        )

      assert Grada.Encode.body(req, 2) ==
               <<1::16, "g", 7::32, 3::16, "m-1", -1::64, 1::32, 1::16, "t", 1::32, 2::32, 42::64,
                 1::16, "x">>
    end

    test "defaults to no generation (-1, empty member)" do
      req = req_offset_commit(group: "g", topics: [])

      assert <<1::16, "g", -1::signed-32, 0::16, -1::signed-64, 0::32>> =
               Grada.Encode.body(req, 2)
    end

    test "response decodes like v0" do
      resp = <<1::32, 1::16, "t", 1::32, 2::32, 0::16>>
      assert [%{name: "t", partitions: [%{id: 2}]}] = Grada.Decode.response(8, 2, resp)
    end
  end

  describe "Fetch request" do
    test "v9+ adds current_leader_epoch per partition" do
      req =
        req_fetch(
          max_wait_time: 100,
          min_bytes: 1,
          max_bytes: 1024,
          topics: [
            req_fetch_topic(
              name: "t",
              partitions: [req_fetch_partition(partition: 3, offset: 42, max_bytes: 512)]
            )
          ]
        )

      v8 = Grada.Encode.body(req, 8)
      v10 = Grada.Encode.body(req, 10)
      assert v8 == Grada.Encode.body(req, 7)
      assert v10 == Grada.Encode.body(req, 9)

      header = <<-1::32, 100::32, 1::32, 1024::32, 1::8, 0::32, -1::32>>
      topic = <<1::32, 1::16, "t", 1::32>>

      assert v8 == header <> topic <> <<3::32, 42::64, -1::64, 512::32>> <> <<0::32>>

      assert v10 ==
               header <> topic <> <<3::32, -1::32, 42::64, -1::64, 512::32>> <> <<0::32>>
    end
  end

  describe "Produce" do
    test "v3-v7 request body: null transactional id, one topic-partition" do
      batch = "batch-bytes"
      body = IO.iodata_to_binary(Grada.Encode.produce_request(3, -1, 1000, [{"t", [{3, batch}]}]))

      assert body ==
               <<-1::signed-16, -1::signed-16, 1000::32, 1::32, 1::16, "t", 1::32, 3::32,
                 byte_size(batch)::32, batch::binary>>
    end

    test "v7 response decodes like v5" do
      partition = <<0::32, 0::16, 77::64, -1::64, 0::64>>
      resp = <<1::32, 1::16, "t", 1::32, partition::binary, 0::32>>

      for vsn <- [5, 6, 7] do
        assert %{"t" => %{0 => %{offset: 77}}} = Grada.Decode.response(0, vsn, resp)
      end
    end
  end

  describe "Fetch response" do
    test "v8-v10 decode like v7" do
      partition = <<0::32, 0::16, 10::64, 10::64, 0::64, -1::32, 0::32>>
      resp = <<0::32, 0::16, 0::32, 1::32, 1::16, "t", 1::32, partition::binary>>

      for vsn <- 7..10 do
        assert %{"t" => %{0 => %{messages: [], high_watermark: 10}}} =
                 Grada.Decode.response(1, vsn, resp)
      end
    end
  end
end
