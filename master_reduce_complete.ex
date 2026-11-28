defmodule MasterReduceComplete do
  def handle(state, pid, n, file) do
    IO.puts("Got reduce task complete from worker #{inspect(pid)}")

    updated_idle_workers =
      if Enum.member?(state.idle_workers, pid) do
        state.idle_workers
      else
        [pid | state.idle_workers]
      end

    #IO.inspect(state.reduced_files, label: "THIS IS REDUCED FILES: ")

    %{
      state
      | reduced_files: Map.put_new(state.reduced_files, n, file),
        busy_workers: Map.delete(state.busy_workers, pid),
        idle_workers: updated_idle_workers
    }
  end
end
