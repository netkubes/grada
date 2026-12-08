# In-process encode/decode microbenchmark (no broker):
#
#   mix run bench/codec/codec_bench.exs
#
# encode: what Grada.Producer does per batch (encode every record, wrap
# them in a v2 batch and a Produce body, flattened as the socket would).
# decode: Grada.Decode.response/3 on a Fetch v10 response.

# results are dropped: keeping them alive would measure the GC instead
measure = fn fun, iters ->
  Enum.each(1..(div(iters, 10) + 1), fn _ -> fun.() end)
  :erlang.garbage_collect()
  {us, _} = :timer.tc(fn -> Enum.each(1..iters, fn _ -> fun.() end) end)
  us / iters
end

records = fn n, size ->
  value = :binary.copy("x", size)
  for i <- 0..(n - 1), do: {"k#{rem(i, 64)}", value, i, []}
end

encode = fn recs, codec ->
  encoded =
    for {k, v, i, h} <- recs do
      {record, _size} = Grada.Encode.record(i, i, k, v, h)
      record
    end

  batch =
    Grada.Encode.record_batch(encoded, length(recs), 0, length(recs), codec, nil, {-1, -1}, -1)

  IO.iodata_to_binary(Grada.Encode.produce_request(8, -1, 1000, [{"bench", [{0, IO.iodata_to_binary(batch)}]}]))
end

fetch_response = fn batches ->
  records = IO.iodata_to_binary(batches)

  <<0::32, 0::16, 0::32, 1::32, 5::16, "bench", 1::32, 0::32, 0::16, 1_000_000::64,
    1_000_000::64, 0::64, 0::32, byte_size(records)::32, records::binary>>
end

IO.puts("case,us_per_op,ns_per_record")

for {name, n, size, nbatches} <- [
      {"100B x160 (16KB batch)", 160, 100, 1},
      {"1KB x16 (16KB batch)", 16, 1024, 1},
      {"100B x160 x64 batches (1MB fetch)", 160, 100, 64}
    ] do
  recs = records.(n, size)
  total = n * nbatches

  if nbatches == 1 do
    us = measure.(fn -> encode.(recs, :none) end, 20_000)
    IO.puts("encode #{name},#{Float.round(us, 2)},#{round(us * 1000 / total)}")
  end

  # the record batch inside the Produce body (after topic "bench", partition 0)
  <<_::binary-size(27), _size::32, batch::binary>> = encode.(recs, :none)
  bin = fetch_response.(List.duplicate(batch, nbatches))
  %{"bench" => %{0 => %{messages: decoded}}} = Grada.Decode.response(1, 10, bin)
  ^total = length(decoded)
  us = measure.(fn -> Grada.Decode.response(1, 10, bin) end, div(200_000, nbatches))
  IO.puts("decode #{name},#{Float.round(us, 2)},#{round(us * 1000 / total)}")
end
