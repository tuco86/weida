# What the package must do from Elixir: load the NIF and its C library at
# the workspace version, and without an argument the in-process part (the
# subject helpers, the refusals, the options, a context; no socket); with
# `full` also a connect to a closed port that fails with a named kind, and a
# round trip against a scripted server: a subscription, a publish with a
# header block, a request answered, and the 503 of a request nobody answers.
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

if :weida_nats.version() != expected do
  raise "libweida_nats is #{:weida_nats.version()}, the workspace #{expected}"
end

# The subject helpers, the refusals and the options.
true = :weida_nats.subject_matches("orders.*", "orders.created")
false = :weida_nats.subject_matches("orders.*", "orders.eu.created")
{:error, %{kind: :InvalidSubject}} = :weida_nats.check_publish_subject("a..b")
:ok = :weida_nats.connection_options_validate(%{name: "smoke", ping_interval_ms: 30_000})
{:error, %{kind: :Configuration}} = :weida_nats.connection_options_validate(%{colour: :blue})

{:error, %{kind: :Configuration}} =
  :weida_nats.connection_options_validate(%{headers: false, no_responders: true})

:jwt = :weida_nats.connection_options_credentials_kind(%{jwt: "eyJ"})
503 = :weida_nats.constant("NO_RESPONDERS_STATUS")
{:error, %{kind: :Runtime}} = :weida_nats.context_current()
{:ok, context} = :weida_nats.context_owned(1)

defmodule Scripted do
  # One NATS connection, scripted: INFO, PONG for each PING, a delivery to
  # each subscription whose subject or inbox wildcard matches, the request's
  # answer from a responder on "service.echo", and the 503 for a request
  # nobody is subscribed to.
  def serve(listener) do
    {:ok, socket} = :gen_tcp.accept(listener)

    :ok =
      :gen_tcp.send(
        socket,
        ~s(INFO {"server_id":"SMOKE","server_name":"smoke","proto":1,"max_payload":1048576,"headers":true}\r\n)
      )

    loop(socket, [])
  end

  defp loop(socket, subs) do
    :ok = :inet.setopts(socket, packet: :line)

    case :gen_tcp.recv(socket, 0) do
      {:ok, line} ->
        line = String.trim_trailing(line, "\r\n")

        case String.split(line, " ", trim: true) do
          ["PING"] ->
            :ok = :gen_tcp.send(socket, "PONG\r\n")
            loop(socket, subs)

          ["SUB", subject, sid] ->
            loop(socket, [{subject, sid} | subs])

          ["PUB" | args] ->
            {subject, reply, count} = pub_args(args)
            payload = body(socket, count)
            publish(socket, subs, subject, reply, payload, nil)
            loop(socket, subs)

          ["HPUB" | args] ->
            {subject, reply, head, total} = hpub_args(args)
            <<block::binary-size(^head), payload::binary>> = body(socket, total)
            publish(socket, subs, subject, reply, payload, block)
            loop(socket, subs)

          _ ->
            loop(socket, subs)
        end

      {:error, _} ->
        :ok
    end
  end

  defp pub_args([s, n]), do: {s, nil, String.to_integer(n)}
  defp pub_args([s, r, n]), do: {s, r, String.to_integer(n)}
  defp hpub_args([s, h, t]), do: {s, nil, String.to_integer(h), String.to_integer(t)}
  defp hpub_args([s, r, h, t]), do: {s, r, String.to_integer(h), String.to_integer(t)}

  defp body(socket, count) do
    :ok = :inet.setopts(socket, packet: :raw)
    {:ok, <<data::binary-size(^count), "\r\n">>} = :gen_tcp.recv(socket, count + 2)
    data
  end

  defp publish(socket, subs, "service.echo", reply, payload, _block) when reply != nil do
    deliver(socket, subs, reply, "pong:" <> payload, nil)
  end

  defp publish(socket, subs, subject, reply, payload, block) do
    if deliver(socket, subs, subject, payload, block) == 0 and reply != nil do
      deliver(socket, subs, reply, "", "NATS/1.0 503\r\n\r\n")
    end
  end

  defp deliver(socket, subs, subject, payload, block) do
    matching = for {pattern, sid} <- subs, matches(pattern, subject), do: sid

    for sid <- matching do
      frame =
        case block do
          nil ->
            "MSG #{subject} #{sid} #{byte_size(payload)}\r\n#{payload}\r\n"

          _ ->
            "HMSG #{subject} #{sid} #{byte_size(block)} #{byte_size(block) + byte_size(payload)}\r\n" <>
              block <> payload <> "\r\n"
        end

      :ok = :gen_tcp.send(socket, frame)
    end

    length(matching)
  end

  defp matches(pattern, subject) do
    tokens(String.split(pattern, "."), String.split(subject, "."))
  end

  defp tokens([">"], [_ | _]), do: true
  defp tokens(["*" | p], [_ | s]), do: tokens(p, s)
  defp tokens([t | p], [t | s]), do: tokens(p, s)
  defp tokens([], []), do: true
  defp tokens(_, _), do: false
end

if full do
  # A closed port: refused, and the failure names its kind.
  {:ok, probe} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
  {:ok, port} = :inet.port(probe)
  :ok = :gen_tcp.close(probe)
  {:error, %{kind: :Io}} = :weida_nats.connect("127.0.0.1", port, %{}, :infinity)

  {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}, reuseaddr: true])
  {:ok, port} = :inet.port(listener)
  server = Task.async(fn -> Scripted.serve(listener) end)

  {:ok, connection} =
    :weida_nats.connection_connect(context, "127.0.0.1", port, %{name: "smoke"}, :infinity)

  {:ok, orders} = :weida_nats.connection_subscribe(connection, "orders.>", :infinity)

  :ok =
    :weida_nats.connection_publish_with(
      connection,
      "orders.created",
      %{headers: [{"Trace-Id", "abc"}], payload: "one"},
      :infinity
    )

  {:ok, %{payload: "one", headers: [{"Trace-Id", "abc"}]}} =
    :weida_nats.subscription_next(orders, :infinity)

  {:ok, %{payload: "pong:ping"}} =
    :weida_nats.connection_request(connection, "service.echo", "ping", 3_600_000, :infinity)

  {:error, %{kind: :NoResponders}} =
    :weida_nats.connection_request(connection, "nobody.listening", "?", 3_600_000, :infinity)

  :ok = :weida_nats.connection_close(connection, :infinity)
  :ok = Task.await(server, :infinity)
end

:weida_nats.drop(context)
part = if full, do: "full", else: "in-process"
IO.puts("beam smoke: ok (elixir #{part}) libweida_nats #{:weida_nats.version()} #{:weida_nats.library_path()}")
