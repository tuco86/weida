# What weida_native_full must do on its own, from Elixir: report the
# workspace version and name this platform's libweida_full by an absolute
# path of a file, the same on every call. That the library reports the
# version for weida and every protocol is its combination program's check
# (combination/), which opens it.
#
# Usage: WEIDA_WORKSPACE_VERSION=<version> ERL_LIBS=<its applications> elixir smoke.exs [full]
#        (the argument changes nothing: everything here is in-process)
expected = System.fetch_env!("WEIDA_WORKSPACE_VERSION")
version = :weida_native_full.version()

if version != expected do
  raise "weida_native_full is #{version}, the workspace #{expected}"
end

path = :weida_native_full.library_path()

if Path.type(path) != :absolute or not File.regular?(path) do
  raise "library_path() is #{path}, which is no absolute path of a file"
end

if :weida_native_full.library_path() != path do
  raise "a second library_path() is #{:weida_native_full.library_path()}, not #{path}"
end

IO.puts("weida_native_full smoke: ok #{version} #{path}")
