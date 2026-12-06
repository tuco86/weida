# What the package must do from Elixir: load the NIF and its C library at
# the workspace version, and without an argument the in-process part (the
# value codec, a message encoded and decoded, an outcome, the refusals and a
# context; no socket); with `full` also a connect to a closed port that
# fails with a named kind, and a send accepted by a scripted peer: the
# protocol header, open, begin, attach, flow, the transfer and its
# disposition, close.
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

if :weida_amqp.version() != expected do
  raise "libweida_amqp is #{:weida_amqp.version()}, the workspace #{expected}"
end

# The codec, a message and an outcome.
value = %{"k" => [1, {:symbol, "s"}, {:binary, <<0, 255>>}, :null]}
^value = :weida_amqp_value.decode(:weida_amqp_value.encode(value))

{:ok, octets} =
  :weida_amqp.message_encode(%{body: "an order", subject: "smoke", application_properties: %{"n" => 7}})

{:ok, %{body: "an order", properties: %{subject: "smoke"}, application_properties: %{"n" => 7}}} =
  :weida_amqp.message_decode(octets)

{:ok, %{name: :released, may_be_redelivered: true}} = :weida_amqp.outcome_new(:released)

# The refusals.
{:error, %{kind: :Configuration}} = :weida_amqp.connection_options_validate(%{max_frame_size: 511})
{:error, %{kind: :Configuration}} = :weida_amqp.outcome_new(:received)
{:ok, %{container_id: "smoke"}} = :weida_amqp.connection_options_validate(%{container_id: "smoke"})
5672 = :weida_amqp.constant("PORT")
"amqp:link:stolen" = :weida_amqp.conditions()[:LinkStolen]

# A context.
{:ok, context} = :weida_amqp.context_owned(1)

defmodule Peer do
  # One AMQP 1.0 connection, scripted for a client that sends: the header,
  # open, begin, attach as the receiver with credit, the transfer settled
  # as accepted, and close.
  @header <<"AMQP", 0, 1, 0, 0>>

  def serve(listener) do
    {:ok, socket} = :gen_tcp.accept(listener)
    {:ok, @header} = :gen_tcp.recv(socket, 8)
    :ok = :gen_tcp.send(socket, @header)
    {0x10, _} = read(socket)
    write(socket, described(0x10, [string("smoke-peer")]))
    {0x11, _} = read(socket)
    write(socket, described(0x11, [<<0x60, 0::16>>, uint(0), uint(400), uint(400)]))
    {0x12, attach} = read(socket)
    write(
      socket,
      described(0x12, [
        string(first_string(attach)),
        uint(0),
        <<0x41>>,
        <<0x40>>,
        <<0x40>>,
        described(0x28, [string("smoke")]),
        described(0x29, [string("q")])
      ])
    )

    write(socket, described(0x13, [uint(0), uint(400), uint(0), uint(400), uint(0), uint(0), uint(10)]))
    {0x14, _} = read(socket)
    write(socket, described(0x15, [<<0x41>>, uint(0), <<0x40>>, <<0x41>>, described(0x24, [])]))
    closing(socket)
  end

  # Reads until the client's close and answers it.
  defp closing(socket) do
    case read(socket) do
      {0x18, _} -> write(socket, described(0x18, []))
      _ -> closing(socket)
    end
  end

  # The next performative past the empty frames of a keep-alive: its code
  # and the octets after the descriptor.
  defp read(socket) do
    {:ok, <<size::32>>} = :gen_tcp.recv(socket, 4)
    {:ok, <<doff, _type, _channel::16, rest::binary>>} = :gen_tcp.recv(socket, size - 4)
    extended = (doff - 2) * 4

    case rest do
      <<_::binary-size(^extended)>> -> read(socket)
      <<_::binary-size(^extended), 0, 0x53, code, body::binary>> -> {code, body}
    end
  end

  # The first field of a performative's list, a string: the link's name.
  defp first_string(<<0xC0, _size, _count, rest::binary>>), do: text(rest)
  defp first_string(<<0xD0, _size::32, _count::32, rest::binary>>), do: text(rest)

  defp text(<<0xA1, n, name::binary-size(n), _::binary>>), do: name
  defp text(<<0xB1, n::32, name::binary-size(n), _::binary>>), do: name

  defp write(socket, body) do
    :ok = :gen_tcp.send(socket, <<byte_size(body) + 8::32, 2, 0, 0::16, body::binary>>)
  end

  defp described(code, items) do
    body = IO.iodata_to_binary(items)
    <<0, 0x53, code, 0xD0, byte_size(body) + 4::32, length(items)::32, body::binary>>
  end

  defp string(text), do: <<0xA1, byte_size(text), text::binary>>
  defp uint(0), do: <<0x43>>
  defp uint(n) when n < 256, do: <<0x52, n>>
  defp uint(n), do: <<0x70, n::32>>
end

if full do
  # A closed port: refused, and the failure names its kind.
  {:ok, probe} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
  {:ok, port} = :inet.port(probe)
  :ok = :gen_tcp.close(probe)

  {:error, %{kind: :Io}} =
    :weida_amqp.connection_connect(context, "127.0.0.1", port, %{container_id: "smoke"}, :infinity)

  {:ok, listener} =
    :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}, reuseaddr: true])

  {:ok, port} = :inet.port(listener)
  peer = Task.async(fn -> Peer.serve(listener) end)

  {:ok, connection} =
    :weida_amqp.connection_connect(context, "127.0.0.1", port, %{container_id: "smoke"}, :infinity)

  {:ok, session} = :weida_amqp.connection_begin(connection, :infinity)
  {:ok, sender} = :weida_amqp.session_attach(session, "smoke-sender", :sender, "q", :infinity)
  {:ok, %{name: :accepted}} = :weida_amqp.link_send(sender, "ping", :infinity)
  :ok = :weida_amqp.connection_close(connection, :infinity)
  :ok = Task.await(peer, :infinity)
end

:weida_amqp.drop(context)
part = if full, do: "full", else: "in-process"
IO.puts("beam smoke: ok (elixir #{part}) libweida_amqp #{:weida_amqp.version()} #{:weida_amqp.library_path()}")
