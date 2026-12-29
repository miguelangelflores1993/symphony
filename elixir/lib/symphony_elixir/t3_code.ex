defmodule SymphonyElixir.T3Code do
  @moduledoc """
  One supervised T3 Code thread per local worker attempt, with one run per turn.
  """
  use GenServer
  @behaviour SymphonyElixir.AgentRunner

  alias SymphonyElixir.{Config, PathSafety, Tracker, Workspace}
  alias SymphonyElixir.T3Code.MCP

  @impl SymphonyElixir.AgentRunner
  def start_session(workspace, opts) do
    with nil <- opts[:worker_host],
         :ok <- Workspace.validate_workspace_path(workspace, nil),
         {:ok, path} <- PathSafety.canonicalize(workspace),
         true <- File.dir?(path) do
      secrets = Tracker.bind_agent_tools().secret_environment_names

      with {:ok, pid} <- GenServer.start(__MODULE__, {self(), path, opts, secrets}) do
        {:ok, %{pid: pid}}
      end
    else
      false -> {:error, :t3_missing_workspace}
      host when is_binary(host) -> {:error, :t3_requires_local_worker}
      {:error, _} = error -> error
    end
  end

  @impl SymphonyElixir.AgentRunner
  def run_turn(%{pid: pid}, prompt, _issue, opts) do
    emit = Keyword.fetch!(opts, :on_message)
    timeout = Config.settings!().codex.turn_timeout_ms

    case GenServer.call(pid, {:send, prompt}, :infinity) do
      {:ok, thread, run} ->
        meta = %{session_id: "#{thread}-#{run}", thread_id: thread, turn_id: run}
        notify = fn event -> emit.(Map.merge(meta, %{event: event, timestamp: DateTime.utc_now()})) end
        notify.(:session_started)

        case wait(pid, System.monotonic_time(:millisecond) + timeout, notify) do
          :ok ->
            notify.(:turn_completed)
            {:ok, Map.put(meta, :result, :turn_completed)}

          {:error, {:t3_run_failed, _}} = error ->
            notify.(:turn_failed)
            error

          {:error, _} = error ->
            # A lost response can leave a live run. Block dispatch until the operator reconciles it.
            notify.(:turn_input_required)
            error
        end

      {:error, _} = error ->
        emit.(%{event: :turn_input_required, timestamp: DateTime.utc_now()})
        error
    end
  end

  defp wait(pid, deadline, notify) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining > 0 do
      case GenServer.call(pid, {:wait, min(remaining, 3_000)}, :infinity) do
        :pending ->
          notify.(:notification)
          wait(pid, deadline, notify)

        result ->
          result
      end
    else
      {:error, :turn_timeout}
    end
  end

  @impl SymphonyElixir.AgentRunner
  def stop_session(%{pid: pid}), do: GenServer.stop(pid)

  @impl GenServer
  def init({owner, path, opts, secrets}) do
    Process.monitor(owner)

    launch = %{
      projectId: opts[:project_id],
      title: "Symphony · #{Path.basename(path)}",
      modelSelection: %{instanceId: opts[:provider], model: opts[:model]},
      runtimeMode: "approval-required",
      workspaceStrategy: %{type: "existing_worktree", worktreePath: path},
      clientRequestId: Ecto.UUID.generate()
    }

    with {:ok, port} <- MCP.connect(secrets),
         {:ok, %{"threadId" => id}} when is_binary(id) <- MCP.call(port, "t3_thread_launch", launch),
         true <- String.trim(id) != "" do
      {:ok, %{port: port, thread: id, run: nil, path: path, opts: opts}}
    else
      {:error, reason} -> {:stop, reason}
      _ -> {:stop, :invalid_t3_thread}
    end
  end

  # Bind without a prompt first. Never let a fallback to the project root or another model execute work.
  @impl GenServer
  def handle_call({:send, prompt}, _from, %{port: port, thread: id, path: path, opts: opts} = state) do
    read = %{threadId: id, limit: 1, maxCharsPerItem: 1}
    message = %{threadId: id, message: prompt, mode: "queue", clientRequestId: Ecto.UUID.generate()}

    expected = %{
      "threadId" => id,
      "projectId" => opts[:project_id],
      "providerInstanceId" => opts[:provider],
      "model" => opts[:model],
      "runtimeMode" => "approval-required",
      "worktreePath" => path,
      "activeRunId" => nil
    }

    with {:ok, %{"thread" => thread}} when is_map(thread) <- MCP.call(port, "t3_thread_read", read),
         true <- Map.take(thread, Map.keys(expected)) == expected,
         {:ok, ^path} <- PathSafety.canonicalize(path),
         true <- File.dir?(path),
         {:ok, %{"threadId" => ^id, "runId" => run, "delivery" => delivery}} when is_binary(run) and delivery in ["started", "queued"] <-
           MCP.call(port, "t3_thread_send", message),
         true <- String.trim(run) != "" do
      {:reply, {:ok, id, run}, %{state | run: run}}
    else
      {:error, _} = error -> {:reply, error, state}
      _ -> {:reply, {:error, :unexpected_t3_thread}, state}
    end
  end

  def handle_call({:wait, timeout}, _from, %{port: port, thread: id, run: run} = state) do
    args = %{threadId: id, runId: run, timeoutMs: timeout, untilDelegatedWorkSettled: true}

    case MCP.call(port, "t3_thread_wait", args) do
      {:ok, %{"threadId" => ^id, "runId" => ^run, "timedOut" => true}} ->
        {:reply, :pending, state}

      {:ok, %{"threadId" => ^id, "runId" => ^run, "timedOut" => false, "status" => status} = reply} ->
        result = get_in(reply, ["resultRun", "status"]) || status
        finish(result, state)

      {:error, _} = error ->
        {:reply, error, state}

      _ ->
        {:reply, {:error, :invalid_t3_run}, state}
    end
  end

  defp finish("completed", state), do: {:reply, :ok, %{state | run: nil}}

  defp finish(status, state) when status in ~w(failed cancelled interrupted rolled_back),
    do: {:reply, {:error, {:t3_run_failed, status}}, %{state | run: nil}}

  defp finish(status, state) when status in ~w(preparing queued starting running waiting),
    do: {:reply, :pending, state}

  defp finish(_, state), do: {:reply, {:error, :invalid_t3_run}, state}

  @impl GenServer
  def handle_info({:DOWN, _, :process, _, _}, state), do: {:stop, :normal, state}
  def handle_info(_, state), do: {:noreply, state}

  @impl GenServer
  def terminate(_, %{port: port, thread: thread, run: run}) do
    if run, do: MCP.call(port, "t3_thread_interrupt", %{threadId: thread, runId: run})
    MCP.close(port)
  end
end
