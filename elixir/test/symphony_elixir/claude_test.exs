defmodule SymphonyElixir.ClaudeTest do
  use SymphonyElixir.TestSupport

  alias SymphonyElixir.Claude
  alias SymphonyElixir.Config.Schema

  @issue %Issue{id: "one", identifier: "TEST-1", title: "Two turns", state: "Todo", dispatchable: true}
  @success ~S({"type":"result","subtype":"success","is_error":false,"result":"done","usage":{"input_tokens":3,"output_tokens":2,"cache_read_input_tokens":5}})

  setup do
    root = Path.dirname(Workflow.workflow_file_path())
    dir = Path.join(root, "TEST-1")
    File.mkdir_p!(dir)
    path = System.get_env("PATH")
    System.put_env("PATH", root <> ":" <> path)
    on_exit(fn -> restore_env("PATH", path) end)
    write_workflow_file!(Workflow.workflow_file_path(), workspace_root: root, agent_backend: "claude", agent_model: "sonnet")
    %{root: root, dir: dir}
  end

  test "Codex stays the default and invalid configurations fail closed" do
    assert {:ok, %{agent: %{backend: :codex}}} = Schema.parse(%{})

    for config <- [
          %{agent: %{backend: "unknown"}},
          %{agent: %{backend: "claude", model: "--bad-option"}},
          %{agent: %{backend: "claude"}, worker: %{ssh_hosts: ["remote"]}}
        ] do
      assert {:error, {:invalid_workflow_config, _}} = Schema.parse(config)
    end
  end

  test "runner pins the CLI across workflow reloads, isolates tracker secrets and sends one prompt per turn", %{root: root, dir: dir} do
    for name <- ["LINEAR_API_KEY", "CLAUDE_CODE_SESSION_ID"] do
      previous = System.get_env(name)
      System.put_env(name, "test-value")
      on_exit(fn -> restore_env(name, previous) end)
    end

    fake_cli(root, """
    test -z "$LINEAR_API_KEY$CLAUDE_CODE_SESSION_ID" || exit 1
    echo "$*" >> args
    while IFS= read -r line; do
      printf '%s\\n' "$line" >> prompts
      echo '{"type":"assistant"}'
      echo '#{@success}'
    done
    """)

    fetcher = fn ["one"] ->
      write_workflow_file!(Workflow.workflow_file_path(), workspace_root: root, codex_command: "exit 1")
      {:ok, [@issue]}
    end

    assert :ok = AgentRunner.run(@issue, self(), max_turns: 2, issue_state_fetcher: fetcher)
    assert_receive {:codex_worker_update, "one", %{event: :session_started, thread_id: id, turn_id: "1"}}
    assert_receive {:codex_worker_update, "one", %{event: :notification}}
    assert_receive {:codex_worker_update, "one", %{event: :session_started, thread_id: ^id, turn_id: "2"}}
    assert_receive {:codex_worker_update, "one", %{event: :turn_completed, turn_id: "2", usage: usage}}
    assert usage.tokenUsage.total == %{inputTokens: 16, outputTokens: 4, totalTokens: 20}
    [args] = File.read!(Path.join(dir, "args")) |> String.split("\n", trim: true)
    assert args =~ "--session-id #{id}"
    assert args =~ "--model sonnet"
    refute args =~ "bypassPermissions"
    [first, second] = File.stream!(Path.join(dir, "prompts")) |> Enum.map(&Jason.decode!/1)
    assert first["message"]["content"] =~ "You are an agent"
    assert second["message"]["content"] =~ "Continuation guidance"
  end

  test "rejects unsafe directories, remote workers and a missing executable", %{root: root, dir: dir} do
    assert {:error, :claude_requires_local_worker} = Claude.start_session(dir, worker_host: "worker")
    assert {:error, {:workspace_equals_root, _, _}} = Claude.start_session(root, [])
    File.ln_s!(System.tmp_dir!(), Path.join(root, "escape"))
    assert {:error, _} = Claude.start_session(Path.join(root, "escape"), [])
    System.put_env("PATH", root)
    assert {:error, :claude_not_found} = Claude.start_session(dir, [])
  end

  test "reports CLI failures and permission blocks instead of completing the issue", %{root: root, dir: dir} do
    for {command, expected, event} <- [
          {"exit 3", {:port_exit, 3}, :turn_failed},
          {"exit 0", {:port_exit, 0}, :turn_failed},
          {"head -c 8388609 /dev/zero", :claude_message_too_large, :turn_failed},
          {"echo invalid", :invalid_claude_output, :turn_failed},
          {~s(echo '{"type":"result","subtype":"success","is_error":true}'), {:claude_failed, "success"}, :turn_failed},
          {~s(echo '{"type":"result","permission_denials":[{}]}'), :approval_required, :approval_required}
        ] do
      fake_cli(root, "read -r prompt\n#{command}")
      assert {:ok, session} = Claude.start_session(dir, [])
      assert {:error, ^expected} = turn(session)
      assert_receive %{event: ^event}
      assert :ok = Claude.stop_session(session)
      assert {:error, :claude_exited} = turn(session)
    end
  end

  @tag capture_log: true
  test "reports failure when a session cannot start", %{dir: dir, root: root} do
    fake_cli(root, "exit 1")
    assert {:error, {:claude_start_failed, _}} = Claude.start_session(dir, model: %{invalid: "argument"})
  end

  test "reports the death of the CLI supervisor mid-turn", %{dir: dir, root: root} do
    fake_cli(root, """
    read -r prompt
    echo '{"type":"system"}'
    read -r next
    """)

    assert {:ok, session} = Claude.start_session(dir, [])

    on_message = fn
      %{event: :notification} -> Process.exit(session.pid, :kill)
      _ -> :ok
    end

    assert {:error, {:claude_exited, :killed}} = Claude.run_turn(session, "run", @issue, on_message: on_message)
    assert :ok = Claude.stop_session(session)
  end

  test "timeout stops a CLI that stays alive after stdin closes", %{root: root, dir: dir} do
    write_workflow_file!(Workflow.workflow_file_path(), workspace_root: root, codex_turn_timeout_ms: 200)
    fake_cli(root, "trap '' TERM\necho $$ > pid\nexec /bin/sleep 60")
    assert {:ok, session} = Claude.start_session(dir, [])
    assert {:error, :turn_timeout} = turn(session)
    assert :ok = Claude.stop_session(session)
    assert_stopped(dir)
  end

  test "worker death terminates the running CLI", %{dir: dir, root: root} do
    fake_cli(root, """
    echo $$ > pid
    read -r prompt
    echo '{"type":"system"}'
    exec /bin/sleep 60
    """)

    parent = self()

    worker =
      spawn(fn ->
        {:ok, session} = Claude.start_session(dir, [])
        send(parent, session.pid)
        Claude.run_turn(session, "run", @issue, on_message: &send(parent, &1))
      end)

    assert_receive pid when is_pid(pid), 1_000
    ref = Process.monitor(pid)
    assert_receive %{event: :notification}, 1_000
    Process.exit(worker, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, _}, 4_000
    assert_stopped(dir)
  end

  defp assert_stopped(dir) do
    pid = File.read!(Path.join(dir, "pid")) |> String.trim()
    assert {_, status} = System.cmd("/bin/kill", ["-0", pid], stderr_to_stdout: true)
    refute status == 0
  end

  defp fake_cli(root, body) do
    script = Path.join(root, "claude")
    File.write!(script, "#!/bin/sh\nset -e\n" <> body <> "\n")
    File.chmod!(script, 0o755)
  end

  defp turn(session), do: Claude.run_turn(session, "run", @issue, on_message: &send(self(), &1))
end
