# What the package must do from Elixir: load the NIF and its C library at
# the workspace version, and without an argument the in-process part (the
# values, the refusals before a connection, a context, a client and a server;
# no socket); with `full` also a request to a closed port that fails with a
# named kind, and a round trip of the package's own client and server: an
# echoed body, and a streamed response with a trailer read as messages.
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

if :weida_http.version() != expected do
  raise "libweida_http is #{:weida_http.version()}, the workspace #{expected}"
end

# The values and the refusals.
{:ok, fields} = :weida_http.fields_new([{"Accept", "*/*"}, {"x-a", "1"}, {"X-A", "2"}])
["1", "2"] = :weida_http.fields_get_all(fields, "x-a")
{:error, %{kind: :EncodeError}} = :weida_http.fields_append(fields, "bad name", "x")
:ok = :weida_http.method_check("PROPFIND")
{:error, %{kind: :ProtocolError}} = :weida_http.status_check(1000)
true = :weida_http.status_is_success(204)
{:ok, %{scheme: :https, host: "example.test", port: 443, path_and_query: "/a?b"}} =
  :weida_http.url_parse("https://example.test/a?b#c")

{:error, %{kind: :InvalidUrl}} = :weida_http.url_parse("ftp://example.test/")
16384 = :weida_http.constant("DEFAULT_MAX_FRAME_SIZE")
{:error, %{kind: :Configuration}} = :weida_http.client_options_validate(%{stream_window: 0})
{:error, %{kind: :Tls}} = :weida_http.client_options_validate(%{tls: %{}})
:ok = :weida_http.client_options_validate(%{tls: %{verify: false}, protocol: :http2})

# A context, a client and a server, and what the library refuses before a
# connection.
{:ok, context} = :weida_http.context_owned(1)
{:ok, client} = :weida_http.client_new(context, %{})
{:ok, server} = :weida_http.server_new(context, %{})
:ok = :weida_http.drop(context)

{:error, %{kind: :Unsupported, condition: "CONNECT"}} =
  :weida_http.client_request(client, "CONNECT", "http://127.0.0.1:9/", :infinity)

{:error, %{kind: :InvalidArgument}} = :weida_http.server_bind_tcp(server, "localhost:80", :infinity)
{:error, %{kind: :Timeout}} = :weida_http.server_accept(server, 0)

if full do
  # A closed port: refused, and the failure names its kind.
  {:ok, probe} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
  {:ok, port} = :inet.port(probe)
  :ok = :gen_tcp.close(probe)
  {:error, %{kind: :Io}} = :weida_http.client_request(client, "GET", "http://127.0.0.1:#{port}/", :infinity)

  # The package's own server answers the package's own client.
  {:ok, {{127, 0, 0, 1}, port}} = :weida_http.server_bind_tcp(server, {{127, 0, 0, 1}, 0}, :infinity)

  serving =
    Task.async(fn ->
      for _ <- 1..2 do
        {:ok, exchange} = :weida_http.server_accept(server, :infinity)

        case exchange.path do
          "/echo" ->
            {:ok, body} = :weida_http.body_reader_collect(exchange, 1024, :infinity)
            :ok = :weida_http.responder_respond_bytes(exchange, 200, [{"x-out", "echo"}], body, :infinity)

          "/stream" ->
            {:ok, writer} = :weida_http.responder_respond(exchange, 200, :undefined, :infinity)
            :ok = :weida_http.body_writer_write(writer, "one", :infinity)
            :ok = :weida_http.body_writer_write(writer, "two", :infinity)
            :ok = :weida_http.body_writer_finish_with_trailers(writer, [{"x-end", "done"}], :infinity)
        end

        :weida_http.drop(exchange)
      end
    end)

  base = "http://127.0.0.1:#{port}"

  {:ok, %{status: 200, version: :"HTTP/1.1", headers: headers} = echoed} =
    :weida_http.client_request(client, "POST", base <> "/echo", :undefined, "ping", :infinity)

  "echo" = :weida_http.fields_get(headers, "x-out")
  {:ok, "ping"} = :weida_http.body_reader_collect(echoed, 1024, :infinity)

  {:ok, %{body: body} = streamed} = :weida_http.client_request(client, "GET", base <> "/stream", :infinity)
  {:ok, _pump} = :weida_http.body_reader_deliver(streamed, self())

  chunks =
    Stream.repeatedly(fn ->
      receive do
        {:weida_http_chunk, ^body, result} -> result
      end
    end)
    |> Enum.take_while(&match?({:ok, _}, &1))
    |> Enum.map(fn {:ok, chunk} -> chunk end)

  "onetwo" = IO.iodata_to_binary(chunks)
  [{"x-end", "done"}] = :weida_http.body_reader_trailers(streamed)
  Task.await(serving, :infinity)
  :ok = :weida_http.server_close(server, :infinity)
end

:weida_http.drop(client)
:weida_http.drop(server)
part = if full, do: "full", else: "in-process"
IO.puts("beam smoke: ok (elixir #{part}) libweida_http #{:weida_http.version()} #{:weida_http.library_path()}")
