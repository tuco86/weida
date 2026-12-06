# What the package must do from Elixir: load the NIF and its C library at
# the workspace version, and without an argument the in-process part (the
# values, the matcher, the refusals, a session and a context; no socket);
# with `full` also a connect to a closed port that fails with a named kind,
# and a round trip against a scripted broker: subscribe, publish at QoS 1,
# and the broker's answer delivered.
#
# Usage: ERL_LIBS=<its applications> WEIDA_WORKSPACE_VERSION=<version> elixir smoke.exs [full]
#        (after `rebar3 compile`; crates/beam/shared/README.md, "The
#        application contract")
full =
  case System.argv() do
    [] -> false
    ["full"] -> true
    _ -> raise "usage: smoke.exs [full]"
  end

expected = System.fetch_env!("WEIDA_WORKSPACE_VERSION")

if :weida_mqtt.version() != expected do
  raise "libweida_mqtt is #{:weida_mqtt.version()}, the workspace #{expected}"
end

# The values, the matcher and the refusals.
true = :weida_mqtt.matches("sport/#", "sport")
false = :weida_mqtt.matches("+", "/finance")
{:error, %{kind: :InvalidTopic}} = :weida_mqtt.check_topic_filter("a/#/b")
{:ok, %{name: "g", filter: "a/+"}} = :weida_mqtt.split_shared("$share/g/a/+")
:ok = :weida_mqtt.connect_options_validate(%{client_id: "smoke", keep_alive_ms: 30_000})

{:error, %{kind: :Configuration}} =
  :weida_mqtt.connect_options_validate(%{authentication_data: "x"})

16 = :weida_mqtt.constant("PUBACK_NO_MATCHING_SUBSCRIBERS")

# A session and a context.
{:ok, session} = :weida_mqtt.session_new("smoke", %{receive_maximum: 7})
7 = :weida_mqtt.session_receive_maximum(session)
:ok = :weida_mqtt.drop(session)
{:error, %{kind: :Closed}} = :weida_mqtt.session_in_flight(session)
{:ok, context} = :weida_mqtt.context_owned(1)

defmodule Broker do
  # One MQTT 5.0 connection, scripted: CONNACK, SUBACK, the PUBACK of the
  # client's publish, and its payload reversed published back.
  def serve(listener) do
    {:ok, socket} = :gen_tcp.accept(listener)
    loop(socket)
  end

  defp loop(socket) do
    case read(socket) do
      {1, _} ->
        send_packet(socket, 2, 0, <<0, 0, 0>>)
        loop(socket)

      {8, <<id::16, _::binary>>} ->
        send_packet(socket, 9, 0, <<id::16, 0, 1>>)
        loop(socket)

      {3, body} ->
        <<size::16, topic::binary-size(size), id::16, rest::binary>> = body
        <<props, _::binary-size(props), payload::binary>> = rest
        send_packet(socket, 4, 0, <<id::16>>)
        reversed = payload |> :binary.bin_to_list() |> Enum.reverse() |> :binary.list_to_bin()
        send_packet(socket, 3, 0, <<byte_size(topic)::16, topic::binary, 0, reversed::binary>>)
        loop(socket)

      :closed ->
        :ok

      _ ->
        loop(socket)
    end
  end

  defp read(socket) do
    case :gen_tcp.recv(socket, 1) do
      {:ok, <<kind::4, _::4>>} ->
        length = varint(socket, 0, 0)
        body = if length == 0, do: <<>>, else: elem(:gen_tcp.recv(socket, length), 1)
        {kind, body}

      {:error, _} ->
        :closed
    end
  end

  defp varint(socket, shift, acc) do
    {:ok, <<more::1, value::7>>} = :gen_tcp.recv(socket, 1)
    acc = Bitwise.bor(acc, Bitwise.bsl(value, shift))
    if more == 1, do: varint(socket, shift + 7, acc), else: acc
  end

  defp send_packet(socket, kind, flags, body) do
    :ok = :gen_tcp.send(socket, <<kind::4, flags::4, byte_size(body), body::binary>>)
  end
end

if full do
  # A closed port: refused, and the failure names its kind.
  {:ok, probe} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
  {:ok, port} = :inet.port(probe)
  :ok = :gen_tcp.close(probe)

  {:error, %{kind: :Io}} =
    :weida_mqtt.client_connect(context, "127.0.0.1:#{port}", %{client_id: "smoke"}, :infinity)

  {:ok, listener} =
    :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}, reuseaddr: true])

  {:ok, port} = :inet.port(listener)
  broker = Task.async(fn -> Broker.serve(listener) end)

  {:ok, {client, events}} =
    :weida_mqtt.client_connect(context, "127.0.0.1:#{port}", %{client_id: "smoke"}, :infinity)

  {:ok, [1]} = :weida_mqtt.client_subscribe(client, [%{filter: "smoke/#", qos: 1}], :infinity)

  {:ok, %{kind: :acknowledged}} =
    :weida_mqtt.client_publish(client, %{topic: "smoke/ping", payload: "ping", qos: 1}, :infinity)

  {:ok, %{topic: "smoke/ping", payload: "gnip"}} = :weida_mqtt.events_recv(events, :infinity)
  :ok = :weida_mqtt.client_disconnect(client, :infinity)
  :eof = :weida_mqtt.events_recv(events, :infinity)
  :ok = Task.await(broker, :infinity)
end

:weida_mqtt.drop(context)
part = if full, do: "full", else: "in-process"
IO.puts("beam smoke: ok (elixir #{part}) libweida_mqtt #{:weida_mqtt.version()} #{:weida_mqtt.library_path()}")
