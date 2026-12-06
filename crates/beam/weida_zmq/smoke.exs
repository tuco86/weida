# What the package must do from Elixir: load the NIF and its C library at
# the workspace version, and without an argument the in-process part (the
# values, the refusals, CURVE keys, ZAP's frames, a context and an inproc://
# round trip; no OS socket); with `full` also a bind to a port in use that
# fails with a named kind, and a REQ/REP round trip over tcp:// whose
# monitor's events arrive as messages.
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

if :weida_zmq.version() != expected do
  raise "libweida_zmq is #{:weida_zmq.version()}, the workspace #{expected}"
end

# The values and the refusals.
1 = :weida_zmq.constant("EFSM")
"inproc://zeromq.zap.01" = :weida_zmq.zap_endpoint()
"STATISTICS" = :weida_zmq.steer_command(:statistics)
{:ok, {public, secret}} = :weida_zmq.curve_keypair()
{:ok, ^public} = :weida_zmq.curve_secret_key_public_key(secret)
{:ok, z85} = :weida_zmq.curve_public_key_to_z85(public)
{:ok, ^public} = :weida_zmq.curve_public_key_parse(z85)
{:ok, frames} = :weida_zmq.zap_reply_allowed("1", "admin")
{:ok, %{status: 200, user_id: "admin"}} = :weida_zmq.zap_reply_decode(frames)
{:error, %{kind: :EINVAL}} = :weida_zmq.context_owned(%{max_sockets: 0})

# A context, and a round trip that never leaves the process.
{:ok, context} = :weida_zmq.context_owned(%{worker_threads: 1})
{:ok, server} = :weida_zmq.socket_new(context, :rep)
{:ok, client} = :weida_zmq.socket_new(context, :req, %{ZMQ_RCVTIMEO: 5000})

{:error, %{kind: :EINVAL}} =
  :weida_zmq.socket_new(context, :pull, %{ZMQ_TCP_KEEPALIVE_IDLE: 1000})

{:ok, "inproc://smoke"} = :weida_zmq.bind(server, "inproc://smoke", :infinity)
:ok = :weida_zmq.connect(client, "inproc://smoke", :infinity)
:ok = :weida_zmq.send(client, "ping", :infinity)
{:ok, ["ping"]} = :weida_zmq.recv(server, :infinity)
{:ok, :queued} = :weida_zmq.send(server, ["pong", "!"], :infinity)
{:ok, ["pong", "!"]} = :weida_zmq.recv(client, :infinity)
{:error, %{kind: :EFSM}} = :weida_zmq.recv(client, :infinity)

if full do
  # A port in use: refused, and the failure names its kind.
  {:ok, holder} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
  {:ok, port} = :inet.port(holder)
  {:ok, taken} = :weida_zmq.socket_new(context, :pull)
  {:error, %{kind: :EADDRINUSE}} = :weida_zmq.bind(taken, "tcp://127.0.0.1:#{port}", :infinity)
  :ok = :gen_tcp.close(holder)

  # A round trip over tcp://, the bound side's monitor delivering its
  # events as messages.
  {:ok, rep} = :weida_zmq.socket_new(context, :rep)
  {:ok, events} = :weida_zmq.monitor(rep, :infinity)
  {:ok, _pump} = :weida_zmq.monitor_deliver(events, self())
  {:ok, endpoint} = :weida_zmq.bind(rep, "tcp://127.0.0.1:0", :infinity)
  {:ok, req} = :weida_zmq.socket_new(context, :req)
  :ok = :weida_zmq.connect(req, endpoint, :infinity)

  answering =
    Task.async(fn ->
      {:ok, [question]} = :weida_zmq.recv(rep, :infinity)
      {:ok, :queued} = :weida_zmq.send(rep, "re: " <> question, :infinity)
    end)

  :ok = :weida_zmq.send(req, "over tcp", :infinity)
  {:ok, ["re: over tcp"]} = :weida_zmq.recv(req, :infinity)
  Task.await(answering, :infinity)

  seen =
    Stream.repeatedly(fn ->
      receive do
        {:weida_zmq_monitor, ^events, {:ok, %{name: name}}} -> name
      end
    end)
    |> Enum.take_while(&(&1 != :handshake_succeeded))

  true = :listening in seen and :accepted in seen
  Enum.each([req, rep, taken], &:weida_zmq.drop/1)
end

Enum.each([client, server], &:weida_zmq.drop/1)
{:ok, 0} = :weida_zmq.context_shutdown(context, :infinity)
:weida_zmq.drop(context)
part = if full, do: "full", else: "in-process"
IO.puts("beam smoke: ok (elixir #{part}) libweida_zmq #{:weida_zmq.version()} #{:weida_zmq.library_path()}")
