defmodule Mix.Tasks.T3.List do
  @moduledoc "Run mix t3.list [search] to discover project IDs and provider/model pairs without starting a turn."
  use Mix.Task

  alias SymphonyElixir.Config.Schema
  alias SymphonyElixir.T3Code.MCP
  alias SymphonyElixir.Workflow

  @shortdoc "List T3 Code projects, provider instances and models over MCP"
  @impl Mix.Task
  def run(args) do
    secrets =
      with {:ok, workflow} <- Workflow.load(),
           {:ok, settings} <- Schema.parse(workflow.config) do
        settings.tracker.secret_environment_names
      else
        {:error, _} -> []
      end

    case MCP.connect(secrets) do
      {:ok, port} ->
        try do
          list_projects(port, %{})
          query = if args == [], do: %{}, else: %{search: Enum.join(args, " ")}

          results =
            for provider <- fetch(port, "orchestrator_capabilities", query)["providers"],
                model <- provider["models"] do
              Mix.shell().info("#{provider["providerInstanceId"]}  #{model["id"]}")
            end

          if results == [] and query[:search] not in [nil, ""] do
            Mix.shell().info("No models matched your search.")
          end

          results
        after
          MCP.close(port)
        end

      {:error, reason} ->
        Mix.raise(inspect(reason))
    end
  end

  defp list_projects(port, args) do
    page = fetch(port, "t3_project_list", args)
    for project <- page["projects"], do: Mix.shell().info("#{project["id"]}  #{project["title"]}")
    if cursor = page["nextCursor"], do: list_projects(port, %{cursor: cursor})
  end

  defp fetch(port, name, args) do
    case MCP.call(port, name, args) do
      {:ok, value} -> value
      {:error, reason} -> Mix.raise(inspect(reason))
    end
  end
end
