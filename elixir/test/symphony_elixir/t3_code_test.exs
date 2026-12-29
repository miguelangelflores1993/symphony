defmodule SymphonyElixir.T3CodeTest do
  use SymphonyElixir.TestSupport

  alias SymphonyElixir.Config.Schema
  alias SymphonyElixir.T3Code
  alias SymphonyElixir.T3Code.MCP

  @issue %Issue{id: "one", identifier: "TEST-1", title: "Two turns", state: "Todo", dispatchable: true}
  @opts [project_id: "project", provider: "opencode", model: "vendor/model"]
  @agent Map.put(Map.new(@opts), :backend, "t3code")

  setup do
    root = Path.dirname(Workflow.workflow_file_path())
    dir = Path.join(root, "TEST-1")
    File.mkdir_p!(dir)
    path = System.get_env("PATH")
    System.put_env("PATH", root <> ":" <> path)
    on_exit(fn -> restore_env("PATH", path) end)
    workflow(root, 10_000)

    executable(root, "t3", ~S"""
    #!/bin/sh
    test -z "$TEST_TRACKER_TOKEN" && test "$*" = "mcp url" || exit 1
    echo https://example.invalid/mcp
    """)

    executable(root, "mcp-remote", proxy())
    %{dir: dir, root: root}
  end

  defp workflow(root, timeout) do
    write_workflow_file!(Workflow.workflow_file_path(),
      workspace_root: root,
      agent_backend: "t3code",
      agent_provider: @opts[:provider],
      agent_model: @opts[:model],
      agent_project_id: @opts[:project_id],
      codex_turn_timeout_ms: timeout
    )
  end

  defp executable(root, name, script) do
    file = Path.join(root, name)
    File.write!(file, script)
    File.chmod!(file, 0o755)
  end

  defp scenario(root, value), do: File.write!(Path.join(root, "scenario"), value)
  defp calls(root), do: Path.join(root, "calls") |> File.stream!() |> Enum.map(&Jason.decode!/1)

  test "requires local workers and an explicit project, provider and model", %{root: root, dir: dir} do
    assert {:ok, %{agent: %{backend: :t3code}}} = Schema.parse(%{agent: @agent})

    for key <- [:provider, :model, :project_id] do
      assert {:error, _} = Schema.parse(%{agent: Map.delete(@agent, key)})
    end

    assert {:error, _} = Schema.parse(%{agent: @agent, worker: %{ssh_hosts: ["remote"]}})
    assert {:error, :t3_requires_local_worker} = T3Code.start_session(dir, worker_host: "remote")
    assert {:error, {:workspace_equals_root, _, _}} = T3Code.start_session(root, @opts)
    assert {:error, :t3_missing_workspace} = T3Code.start_session(Path.join(root, "missing"), @opts)
  end

  test "reuses one verified T3 thread for two turns, including a wait timeout and a workflow reload", %{root: root} do
    fetcher = fn ["one"] ->
      write_workflow_file!(Workflow.workflow_file_path(), workspace_root: root)
      {:ok, [@issue]}
    end

    assert :ok = AgentRunner.run(@issue, self(), max_turns: 2, issue_state_fetcher: fetcher)
    assert_receive {:codex_worker_update, "one", %{event: :session_started, session_id: "thread-1"}}
    assert_receive {:codex_worker_update, "one", %{event: :notification}}
    assert_receive {:codex_worker_update, "one", %{event: :turn_completed, session_id: "thread-2"}}
    assert [%{"name" => "t3_thread_launch", "arguments" => launch} | rest] = calls(root)
    assert launch["modelSelection"] == %{"instanceId" => "opencode", "model" => "vendor/model"}
    assert launch["runtimeMode"] == "approval-required"
    assert launch["workspaceStrategy"]["type"] == "existing_worktree"
    assert String.ends_with?(launch["workspaceStrategy"]["worktreePath"], "/TEST-1")
    refute Map.has_key?(launch, "message")
    assert Enum.map(rest, & &1["name"]) == ~w(t3_thread_read t3_thread_send t3_thread_wait t3_thread_wait t3_thread_read t3_thread_send t3_thread_wait)
    [first, second] = for %{"name" => "t3_thread_send", "arguments" => args} <- rest, do: args
    assert first["clientRequestId"] != second["clientRequestId"]
    assert second["message"] =~ "Continuation guidance"
  end

  test "rejects a different checkout, provider, busy thread or inaccessible thread before sending work", %{root: root, dir: dir} do
    for mode <- ~w(root provider busy denied) do
      scenario(root, mode)
      assert {:ok, session} = T3Code.start_session(dir, @opts)
      assert {:error, _} = T3Code.run_turn(session, "private", @issue, on_message: &send(self(), &1))
      assert_receive %{event: :turn_input_required}
      T3Code.stop_session(session)
    end

    refute Enum.any?(calls(root), &(&1["name"] == "t3_thread_send"))
  end

  for kind <- ~w(empty whitespace) do
    test "rejects #{kind} thread IDs before reading or sending", %{root: root, dir: dir} do
      scenario(root, unquote(kind <> "_thread"))
      assert {:error, :invalid_t3_thread} = T3Code.start_session(dir, @opts)
      assert Enum.map(calls(root), & &1["name"]) == ~w(t3_thread_launch)
    end

    test "requires input for #{kind} run IDs without waiting or interrupting", %{root: root, dir: dir} do
      scenario(root, unquote(kind <> "_run"))
      assert {:ok, session} = T3Code.start_session(dir, @opts)
      result = T3Code.run_turn(session, "test", @issue, on_message: &send(self(), &1))
      T3Code.stop_session(session)

      assert {:error, :unexpected_t3_thread} = result
      assert_receive %{event: :turn_input_required}
      refute_received %{event: :session_started}
      assert Enum.map(calls(root), & &1["name"]) == ~w(t3_thread_launch t3_thread_read t3_thread_send)
    end
  end

  test "fails closed on ambiguous launch and failed turns", %{root: root, dir: dir} do
    scenario(root, "invalid_launch")
    assert {:error, :invalid_t3_thread} = T3Code.start_session(dir, @opts)
    scenario(root, "invalid_init")
    assert {:error, :t3_mcp_initialization_failed} = T3Code.start_session(dir, @opts)

    for {mode, reason} <- [
          {"failed", {:t3_run_failed, "failed"}},
          {"invalid_run", :invalid_t3_run},
          {"rpc", :mcp_rpc_error},
          {"lost", :mcp_disconnected},
          {"unknown", :invalid_t3_run}
        ] do
      scenario(root, mode)
      assert {:ok, session} = T3Code.start_session(dir, @opts)
      send(session.pid, :stray_notification)
      assert {:error, ^reason} = T3Code.run_turn(session, "test", @issue, on_message: &send(self(), &1))
      expected = if mode == "failed", do: :turn_failed, else: :turn_input_required
      assert_receive %{event: ^expected}
      T3Code.stop_session(session)
    end
  end

  test "a turn deadline interrupts the outstanding run", %{root: root, dir: dir} do
    scenario(root, "waiting")
    workflow(root, 20)
    assert {:ok, session} = T3Code.start_session(dir, @opts)
    assert {:error, :turn_timeout} = T3Code.run_turn(session, "test", @issue, on_message: fn _ -> :ok end)
    T3Code.stop_session(session)
    assert List.last(calls(root))["name"] == "t3_thread_interrupt"
  end

  test "worker death interrupts only its own active run", %{root: root, dir: dir} do
    scenario(root, "waiting")
    parent = self()

    owner =
      spawn(fn ->
        {:ok, session} = T3Code.start_session(dir, @opts)

        T3Code.run_turn(session, "test", @issue,
          on_message: fn %{event: :session_started} ->
            send(parent, {:started, session.pid})

            receive do
              :never -> :ok
            end
          end
        )
      end)

    assert_receive {:started, pid}, 3000
    ref = Process.monitor(pid)
    Process.exit(owner, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :normal}, 3000
    assert List.last(calls(root)) == %{"name" => "t3_thread_interrupt", "arguments" => %{"threadId" => "thread", "runId" => "1"}}
  end

  test "discovery lists paged projects and model IDs without starting a run", %{root: root} do
    output = ExUnit.CaptureIO.capture_io(fn -> Mix.Tasks.T3.List.run(["vendor"]) end)
    assert output =~ "project  Example"
    assert output =~ "opencode  vendor/model"
    assert List.last(calls(root))["arguments"] == %{"search" => "vendor"}
    scenario(root, "denied")
    Workflow.set_workflow_file_path(Path.join(root, "missing-workflow.md"))
    assert_raise Mix.Error, fn -> Mix.Tasks.T3.List.run([]) end
    System.put_env("PATH", root)
    File.rm!(Path.join(root, "t3"))
    assert_raise Mix.Error, ~r/missing_executable/, fn -> Mix.Tasks.T3.List.run([]) end
    executable(root, "t3", "#!/bin/sh\nexit 1\n")
    assert {:error, :t3_server_unavailable} = MCP.connect([])
  end

  test "MCP handles notifications, pings, text results, malformed responses and disconnects", %{root: root} do
    name = "TEST_TRACKER_TOKEN"
    old = System.get_env(name)
    System.put_env(name, "fake")
    on_exit(fn -> restore_env(name, old) end)
    assert {:ok, port} = MCP.connect([name])
    assert {:ok, %{"ok" => true}} = MCP.call(port, "text", %{})

    for tool <- ~w(bad_text bad_result bad_json) do
      assert {:error, :invalid_mcp_response} = MCP.call(port, tool, %{})
    end

    assert {:error, :mcp_timeout} = MCP.call(port, "silent", %{}, 20)
    assert {:error, :mcp_disconnected} = MCP.call(port, "disconnect", %{})
    assert {:error, :mcp_disconnected} = MCP.call(port, "closed", %{})
    assert :ok = MCP.close(port)
    assert File.exists?(Path.join(root, "calls"))
    assert {:ok, port} = MCP.connect([name])
    assert {:error, :mcp_message_too_large} = MCP.call(port, "large", %{})
    MCP.close(port)
  end

  defp proxy do
    ~S"""
    #!/usr/bin/env python3
    import json, os, pathlib, sys
    root = pathlib.Path(__file__).parent
    assert sys.argv[1] == 'https://example.invalid/mcp' and 'TEST_TRACKER_TOKEN' not in os.environ
    mode = (root/'scenario').read_text() if (root/'scenario').exists() else ''
    run = waits = 0
    def write(**kw):
        print(json.dumps(dict(jsonrpc="2.0", **kw)), flush=True)
    for line in sys.stdin:
        msg = json.loads(line)
        if 'method' not in msg or 'id' not in msg: continue
        i = msg['id']
        if msg['method'] == 'initialize':
            write(id=i, result={'protocolVersion': 'unknown' if mode=='invalid_init' else '2025-06-18'})
            continue
        p = msg['params']
        with (root/'calls').open('a') as f: print(json.dumps(p), file=f)
        tool, a = p['name'], p['arguments']
        data = {}
        if tool == 't3_thread_launch':
            path = a['workspaceStrategy']['worktreePath']
            if mode != 'invalid_launch':
                data = dict(threadId={'empty_thread': '', 'whitespace_thread': ' \t\n'}.get(mode, 'thread'))
        elif mode == 'denied':
            write(id=i, result=dict(isError=True,content=[dict(text='private failure')]))
            continue
        elif tool == 't3_project_list':
            data = dict(projects=[dict(id='project',title='Example')]) if a else dict(nextCursor=1,projects=[])
        elif tool == 'orchestrator_capabilities':
            data = dict(providers=[dict(providerInstanceId='opencode',models=[dict(id='vendor/model')])])
        elif tool == 't3_thread_read':
            data = dict(thread=dict(threadId='thread',projectId='project',model='vendor/model',
                providerInstanceId='other' if mode=='provider' else 'opencode',
                activeRunId='busy' if mode=='busy' else None, runtimeMode='approval-required',
                worktreePath=None if mode=='root' else path))
        elif tool == 't3_thread_send':
            run += 1
            run_id = {'empty_run': '', 'whitespace_run': ' \t\n'}.get(mode, str(run))
            data = dict(threadId='thread',runId=run_id,delivery='started')
        elif tool == 't3_thread_wait':
            assert a['runId'] == str(run)
            waits += 1
            if mode == 'lost': break
            if mode == 'rpc':
                write(id=i,error=dict(code=-1))
                continue
            data = dict(threadId='thread',runId='wrong' if mode=='invalid_run' else str(run),
                timedOut=waits==1, status=mode if mode in ['failed','waiting','unknown'] else 'completed')
        elif tool == 'text' or tool == 'bad_text':
            write(method='notifications/foo')
            write(method='ping',id='ping')
            assert json.loads(next(sys.stdin))['id']=='ping'
            write(id=i,result=dict(content=[dict(type='text',text='{"ok":true}' if tool=='text' else 'invalid')]))
            continue
        elif tool == 'bad_json':
            print('bad json',flush=True)
            continue
        elif tool == 'bad_result':
            write(id=i,result={})
            continue
        elif tool == 'silent': continue
        elif tool == 'disconnect': break
        elif tool == 'large':
            try: print('x'*8388609,flush=True)
            except BrokenPipeError: pass
            break
        write(id=i,result=dict(structuredContent=data))
    """
  end
end
