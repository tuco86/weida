# What a REQ/REP round trip costs from the BEAM, against the Rust one.
#
# The same shape as crates/zmq/weida-zmq/examples/roundtrip_cost.rs, the
# Python package's roundtrip_cost.py and the JavaScript package's
# roundtrip_cost.mjs: one request out, one reply back, over inproc:// and
# over loopback tcp://, at an empty payload and at 1 KiB, the median of 2000
# round trips after 200 to warm up, one process driving both sockets, so the
# medians are comparable and the difference is the language boundary rather
# than the measurement. The numbers are in docs/libraries/zmq-beam.md
# section 9.1.
#
# Usage: ERL_LIBS=<its applications> elixir roundtrip_cost.exs
#        (after `rebar3 compile`, as smoke.exs)
rounds = 2000
warm_up = 200

median = fn samples -> Enum.at(Enum.sort(samples), div(length(samples), 2)) end

round_trips = fn transport, size ->
  {:ok, context} = :weida_zmq.context_owned(%{worker_threads: 2})
  {:ok, server} = :weida_zmq.socket_new(context, :rep)
  {:ok, client} = :weida_zmq.socket_new(context, :req)
  endpoint = if transport == "inproc", do: "inproc://cost", else: "tcp://127.0.0.1:0"
  {:ok, bound} = :weida_zmq.bind(server, endpoint, :infinity)
  :ok = :weida_zmq.connect(client, bound, :infinity)
  payload = :binary.copy(<<0>>, size)

  samples =
    for n <- 1..(warm_up + rounds) do
      started = System.monotonic_time(:nanosecond)
      :ok = :weida_zmq.send(client, payload, :infinity)
      {:ok, request} = :weida_zmq.recv(server, :infinity)
      {:ok, :queued} = :weida_zmq.send(server, request, :infinity)
      {:ok, _} = :weida_zmq.recv(client, :infinity)
      {n, System.monotonic_time(:nanosecond) - started}
    end

  Enum.each([client, server], &:weida_zmq.drop/1)
  {:ok, 0} = :weida_zmq.context_shutdown(context, :infinity)
  :weida_zmq.drop(context)
  median.(for {n, ns} <- samples, n > warm_up, do: ns)
end

IO.puts(String.pad_trailing("case", 28) <> String.pad_leading("median (ns)", 14))

for transport <- ["inproc", "tcp"], size <- [0, 1024] do
  ns = round_trips.(transport, size)
  IO.puts(String.pad_trailing("weida_zmq beam #{transport}/#{size}", 28) <> String.pad_leading("#{ns}", 14))
end
