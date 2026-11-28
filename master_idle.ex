defmodule MasterIdle do
  def handle(state, pid) do
    state =
      if Map.has_key?(state.monitored_workers, pid) do
        state
      else
        ref = Process.monitor(pid)

        %{
          state
          | monitored_workers: Map.put(state.monitored_workers, pid, ref)
        }
      end

    if Map.has_key?(state.busy_workers, pid) do
      # Worker has already been assigned work, ignore.
      state
    else
      remaining_idle_workers = List.delete(state.idle_workers, pid)

      state = %{
        state
        | idle_workers: remaining_idle_workers
      }

      map_phase_complete =
        Enum.all?(state.original_indexed_files, fn {index, file} ->
          Map.has_key?(state.mapped_files, index)
        end)

      # Meaning not all indexed_files are completed and put into mapped_files. We still execute the map phase
      if not map_phase_complete do
        # MAP PHASE
        state = MasterIdleMap.handle(state, pid)
      else
        # REDUCE PHASE
        state = MasterIdleReduce.handle(state, pid)
      end
    end
  end
end
