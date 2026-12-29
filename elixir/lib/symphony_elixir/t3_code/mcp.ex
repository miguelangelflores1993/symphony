defmodule SymphonyElixir.T3Code.MCP do
  @moduledoc false

  @protocol "2025-06-18"
  @timeout 15_000

  @spec connect([String.t()]) :: {:ok, port()} | {:error, term()}
  def connect(secrets) do
    env = for name <- secrets, is_binary(name) and name =~ ~r/^[A-Za-z_][A-Za-z0-9_]*$/, do: {name, nil}

    with {:ok, t3} <- executable("t3"),
         {:ok, proxy} <- executable("mcp-remote"),
         {output, 0} <- System.cmd(t3, ["mcp", "url"], env: env) do
      open(proxy, String.trim(output), for({name, _} <- env, do: {String.to_charlist(name), false}))
    else
      {:error, _} = error -> error
      _ -> {:error, :t3_server_unavailable}
    end
  end

  defp executable(name) do
    case System.find_executable(name) do
      nil -> {:error, {:missing_executable, name}}
      path -> {:ok, path}
    end
  end

  defp open(proxy, url, env) do
    args = [url, "--transport", "http-only", "--auth-timeout", "120", "--silent"]
    port = Port.open({:spawn_executable, proxy}, [:binary, :exit_status, line: 8_388_608, env: env, args: args])
    init = %{protocolVersion: @protocol, capabilities: %{}, clientInfo: %{name: "symphony", version: "1.0"}}

    with {:ok, %{"protocolVersion" => @protocol}} <- request(port, "initialize", init, 130_000),
         :ok <- write(port, %{method: "notifications/initialized", params: %{}}) do
      {:ok, port}
    else
      _ ->
        close(port)
        {:error, :t3_mcp_initialization_failed}
    end
  end

  @spec call(port(), String.t(), map(), non_neg_integer()) :: {:ok, map()} | {:error, term()}
  def call(port, name, args, timeout \\ @timeout) do
    case request(port, "tools/call", %{name: name, arguments: args}, timeout) do
      {:ok, %{"isError" => true}} -> {:error, {:t3_tool_failed, name}}
      {:ok, %{"structuredContent" => value}} when is_map(value) -> {:ok, value}
      {:ok, %{"content" => [%{"type" => "text", "text" => text} | _]}} -> decode_text(text)
      {:ok, _} -> {:error, :invalid_mcp_response}
      error -> error
    end
  end

  defp decode_text(text) do
    case Jason.decode(text) do
      {:ok, value} when is_map(value) -> {:ok, value}
      _ -> {:error, :invalid_mcp_response}
    end
  end

  defp request(port, method, params, timeout) do
    id = System.unique_integer([:positive])

    with :ok <- write(port, %{id: id, method: method, params: params}) do
      receive_response(port, id, System.monotonic_time(:millisecond) + timeout)
    end
  end

  defp write(port, message) do
    Port.command(port, [Jason.encode_to_iodata!(Map.put(message, :jsonrpc, "2.0")), "\n"])
    :ok
  rescue
    ArgumentError -> {:error, :mcp_disconnected}
  end

  defp receive_response(port, id, deadline) do
    receive do
      {^port, {:data, {:eol, line}}} ->
        case Jason.decode(line) do
          {:ok, %{"id" => ^id, "result" => result}} ->
            {:ok, result}

          {:ok, %{"id" => ^id, "error" => _}} ->
            {:error, :mcp_rpc_error}

          {:ok, %{"method" => "ping", "id" => ping}} ->
            write(port, %{id: ping, result: %{}})
            receive_response(port, id, deadline)

          {:ok, %{}} ->
            receive_response(port, id, deadline)

          _ ->
            {:error, :invalid_mcp_response}
        end

      {^port, {:data, {:noeol, _}}} ->
        {:error, :mcp_message_too_large}

      {^port, {:exit_status, _}} ->
        {:error, :mcp_disconnected}
    after
      max(0, deadline - System.monotonic_time(:millisecond)) -> {:error, :mcp_timeout}
    end
  end

  @spec close(port()) :: :ok
  def close(port) do
    Port.close(port)
    :ok
  rescue
    ArgumentError -> :ok
  end
end
