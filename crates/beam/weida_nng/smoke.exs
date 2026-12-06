# What the package must do from Elixir: load the NIF and its C library at
# the workspace version, and without an argument the in-process part (the
# values, the option table, the refusals, and a REQ/REP round trip over
# inproc:// whose pipe a pipe-event process admits; no OS socket); with
# `full` also a dial to a closed port that fails with a named kind, a
# round trip over tcp:// and a survey.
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

if :weida_nng.version() != expected do
  raise "libweida_nng is #{:weida_nng.version()}, the workspace #{expected}"
end

# The values, the option table and the refusals.
%{req: 0x30, rep: 0x31} = :weida_nng.protocols()
50 = length(:weida_nng.options())
%{honoured: false} = :weida_nng.option("NNG_OPT_ZT_HOME")
{:ok, %{max_ttl: 4, recv_timeout_us: 250_000}} =
  :weida_nng.socket_options_validate(%{max_ttl: 4, recv_timeout_ms: 250})

{:error, %{kind: :EINVAL}} = :weida_nng.socket_options_validate(%{max_ttl: 0})
1024 = :weida_nng.constant("DEFAULT_MAX_PIPES")
{:error, %{kind: :ESTATE}} = :weida_nng.context_current()

{:ok, context} = :weida_nng.context_new()
{:error, %{kind: :ENOTSUP, message: refused}} = :weida_nng.req_socket_new(context, %{send_depth: 4})
true = String.contains?(refused, "NNG_OPT_SENDBUF")

# A REQ/REP round trip over inproc://, its pipe admitted by this process.
{:ok, server} = :weida_nng.rep_socket_new(context)
{:ok, client} = :weida_nng.req_socket_new(context)
{:ok, queue} = :weida_nng.socket_pipe_events(server, self())
{:ok, url} = :weida_nng.socket_listen(server, "inproc://smoke", :infinity)
dialling = Task.async(fn -> :weida_nng.socket_dial(client, url, :infinity) end)

event =
  receive do
    {:weida_nng_pipe_event, ^queue, {:ok, %{kind: :add_pre} = event}} -> event
  end

%{pipe: %{peer: :req, role: :listen}} = event
:ok = :weida_nng.pipe_event_accept(event)
{:ok, ^url} = Task.await(dialling, :infinity)
:ok = :weida_nng.socket_send(client, "ping", :infinity)
{:ok, "ping"} = :weida_nng.socket_recv(server, :infinity)
:ok = :weida_nng.socket_send(server, "pong", :infinity)
{:ok, "pong"} = :weida_nng.socket_recv(client, :infinity)
:ok = :weida_nng.socket_pipe_events_close(server)

# A handle no later code names may be collected, which closes a socket:
# each is dropped once its part is done, which also keeps it to here.
for socket <- [server, client], do: :ok = :weida_nng.drop(socket)

if full do
  # A closed port: refused, and the failure names its kind.
  {:ok, probe} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
  {:ok, port} = :inet.port(probe)
  :ok = :gen_tcp.close(probe)
  {:ok, pusher} = :weida_nng.push_socket_new(context)

  {:error, %{kind: :ECONNREFUSED}} =
    :weida_nng.socket_dial(pusher, "tcp://127.0.0.1:#{port}", :infinity)

  # A round trip over tcp://, and a survey answered inside its deadline.
  {:ok, puller} = :weida_nng.pull_socket_new(context)
  {:ok, tcp} = :weida_nng.socket_listen(puller, "tcp://127.0.0.1:0", :infinity)
  {:ok, _} = :weida_nng.socket_dial(pusher, tcp, :infinity)
  :ok = :weida_nng.socket_send(pusher, "over tcp", :infinity)
  {:ok, "over tcp"} = :weida_nng.socket_recv(puller, :infinity)

  {:ok, surveyor} = :weida_nng.surveyor_socket_new(context, %{survey_time_ms: 5000})
  {:ok, respondent} = :weida_nng.respondent_socket_new(context)
  {:ok, surveyed} = :weida_nng.socket_listen(surveyor, "tcp://127.0.0.1:0", :infinity)
  {:ok, _} = :weida_nng.socket_dial(respondent, surveyed, :infinity)

  # A survey sent before the surveyor has the pipe reaches nobody.
  pipe = fn pipe ->
    if :weida_nng.socket_pipe_count(surveyor) == 0 do
      Process.sleep(5)
      pipe.(pipe)
    end
  end

  pipe.(pipe)

  :ok = :weida_nng.socket_send(surveyor, "who is there", :infinity)
  {:ok, "who is there"} = :weida_nng.socket_recv(respondent, :infinity)
  :ok = :weida_nng.socket_send(respondent, "here", :infinity)
  {:ok, "here"} = :weida_nng.socket_recv(surveyor, :infinity)
  for socket <- [pusher, puller, surveyor, respondent], do: :ok = :weida_nng.drop(socket)
end

# A dropped socket closes on the reactor; the shutdown waits for that up to
# the close budget and reports what is still open, a count no claim here
# depends on.
{:ok, _open} = :weida_nng.context_shutdown(context, :infinity)
part = if full, do: "full", else: "in-process"
IO.puts("beam smoke: ok (elixir #{part}) libweida_nng #{:weida_nng.version()} #{:weida_nng.library_path()}")
