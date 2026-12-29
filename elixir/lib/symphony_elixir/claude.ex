defmodule SymphonyElixir.Claude do
  @moduledoc """
  One local Claude Code process per work item, with one JSON result per turn.
  """
  @behaviour SymphonyElixir.AgentRunner

  alias SymphonyElixir.{Config, Tracker, Workspace}

  @args ~w(-p --verbose --input-format stream-json --output-format stream-json
           --no-session-persistence --permission-mode acceptEdits --permission-prompts none)

  @impl true
  @spec start_session(Path.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def start_session(workspace, opts) do
    with nil <- opts[:worker_host],
         :ok <- Workspace.validate_workspace_path(workspace, nil),
         executable when is_binary(executable) <- System.find_executable("claude") do
      id = Ecto.UUID.generate()
      args = @args ++ ["--session-id", id] ++ if(opts[:model], do: ["--model", opts[:model]], else: [])

      owner = self()
      env = child_env()

      {pid, ref} = spawn_monitor(fn -> supervise_cli(owner, executable, workspace, args, env) end)

      receive do
        {^pid, port} ->
          {:ok, %{port: port, pid: pid, ref: ref, thread_id: id, counts: :counters.new(3, [])}}

        {:DOWN, ^ref, :process, ^pid, reason} ->
          {:error, {:claude_start_failed, reason}}
      end
    else
      nil -> {:error, :claude_not_found}
      host when is_binary(host) -> {:error, :claude_requires_local_worker}
      {:error, _} = error -> error
    end
  end

  # Closing stdin alone lets an active Claude turn keep running after worker cancellation.
  defp supervise_cli(owner, executable, workspace, args, env) do
    monitor = Process.monitor(owner)
    port = Port.open({:spawn_executable, executable}, [:binary, :exit_status, line: 8_388_608, cd: workspace, args: args, env: env])
    send(owner, {self(), port})
    relay(port, owner, monitor)
  end

  defp relay(port, owner, monitor) do
    receive do
      {^port, {:data, _}} = message ->
        send(owner, message)
        relay(port, owner, monitor)

      {^port, {:exit_status, _}} = message ->
        send(owner, message)

      {:DOWN, ^monitor, :process, ^owner, _} ->
        terminate_cli(port)

      :stop ->
        terminate_cli(port)
    end
  end

  defp terminate_cli(port) do
    with {:os_pid, pid} <- Port.info(port, :os_pid) do
      System.cmd("/bin/kill", ["-TERM", Integer.to_string(pid)], stderr_to_stdout: true)

      receive do
        {^port, {:exit_status, _}} -> :ok
      after
        2_000 -> System.cmd("/bin/kill", ["-KILL", Integer.to_string(pid)], stderr_to_stdout: true)
      end
    end
  end

  defp child_env do
    names = Tracker.bind_agent_tools().secret_environment_names

    for name <- ["CLAUDECODE", "CLAUDE_CODE_SESSION_ID", "CLAUDE_CODE_HOST_SESSION_ID" | names],
        is_binary(name) and name =~ ~r/^[A-Za-z_][A-Za-z0-9_]*$/,
        do: {String.to_charlist(name), false}
  end

  @impl true
  @spec run_turn(map(), String.t(), map(), keyword()) :: {:ok, map()} | {:error, term()}
  def run_turn(%{port: port, counts: counts, thread_id: id} = session, prompt, _issue, opts) do
    :counters.add(counts, 1, 1)
    turn = Integer.to_string(:counters.get(counts, 1))
    metadata = %{thread_id: id, turn_id: turn, session_id: "#{id}-#{turn}"}
    on_message = Keyword.fetch!(opts, :on_message)
    emit = fn event, details -> on_message.(Map.merge(metadata, Map.merge(details, %{event: event, timestamp: DateTime.utc_now()}))) end
    input = Jason.encode_to_iodata!(%{type: "user", message: %{role: "user", content: prompt}})

    with :ok <- send_prompt(port, input) do
      emit.(:session_started, %{})

      case await_result(session, emit, Config.settings!().codex.turn_timeout_ms) do
        {:ok, result} ->
          finish(session, metadata, emit, result)

        {:error, reason} = error ->
          emit.(:turn_failed, %{reason: reason})
          error
      end
    end
  end

  defp send_prompt(port, input) do
    Port.command(port, [input, "\n"])
    :ok
  rescue
    ArgumentError -> {:error, :claude_exited}
  end

  defp await_result(%{port: port, ref: ref} = session, emit, timeout) do
    receive do
      {^port, {:data, {:eol, line}}} ->
        case Jason.decode(line) do
          {:ok, %{"type" => "result"} = result} ->
            {:ok, result}

          {:ok, %{"type" => type}} when is_binary(type) ->
            emit.(:notification, %{payload: %{"method" => "claude/#{type}"}})
            await_result(session, emit, timeout)

          _ ->
            {:error, :invalid_claude_output}
        end

      {^port, {:data, {:noeol, _}}} ->
        {:error, :claude_message_too_large}

      {:DOWN, ^ref, :process, _, reason} ->
        {:error, {:claude_exited, reason}}

      {^port, {:exit_status, status}} ->
        {:error, {:port_exit, status}}
    after
      timeout -> {:error, :turn_timeout}
    end
  end

  defp finish(%{counts: counts}, metadata, emit, result) do
    usage = token_totals(counts, result["usage"] || %{})

    cond do
      match?([_ | _], result["permission_denials"]) ->
        emit.(:approval_required, %{usage: usage})
        {:error, :approval_required}

      result["subtype"] == "success" and result["is_error"] == false ->
        emit.(:turn_completed, %{usage: usage})
        {:ok, Map.put(metadata, :result, result["result"])}

      true ->
        emit.(:turn_failed, %{usage: usage})
        {:error, {:claude_failed, result["subtype"]}}
    end
  end

  # Claude reports per-turn usage, while Symphony computes deltas from session totals.
  defp token_totals(counts, usage) do
    input = (usage["input_tokens"] || 0) + (usage["cache_creation_input_tokens"] || 0) + (usage["cache_read_input_tokens"] || 0)
    :counters.add(counts, 2, input)
    :counters.add(counts, 3, usage["output_tokens"] || 0)
    total_in = :counters.get(counts, 2)
    total_out = :counters.get(counts, 3)
    %{tokenUsage: %{total: %{inputTokens: total_in, outputTokens: total_out, totalTokens: total_in + total_out}}}
  end

  @impl true
  @spec stop_session(map()) :: :ok
  def stop_session(%{pid: pid, ref: ref}) do
    Process.demonitor(ref, [:flush])
    stopped = Process.monitor(pid)
    send(pid, :stop)

    receive do
      {:DOWN, ^stopped, :process, ^pid, _} -> :ok
    end
  end
end
