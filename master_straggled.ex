defmodule MasterStraggler do
  def handle(state, pid, index, file) do
    # check whether this attempt is still running
    # and whether task n is still not complete
    # Reassign now or mark it pending.

    task = Map.get(state.busy_workers, pid)

    if task == {:map, index, file} or task == {:reduce, index, file} do
      case task do
        {:map, index, file} ->
          completed = Map.has_key?(state.mapped_files, index)

          # the file should not be complete, meaning it should not exist inside of mapped_files.
          state =
            if Map.has_key?(state.busy_workers, pid) and not completed do
              if length(state.idle_workers) > 0 do
                [idle_worker | remaining_idle_workers] = state.idle_workers

                send(idle_worker, {:map, index, file, state.nR})
                Process.send_after(self(), {:straggled_task, idle_worker, index, file}, 5000)

                %{
                  state
                  | busy_workers: Map.put(state.busy_workers, idle_worker, {:map, index, file}),
                    idle_workers: remaining_idle_workers
                }
              else
                # No available idle workers. Add file back to the front of indexed_files to be processed by next available worker.
                file_exists = List.keymember?(state.indexed_files, index, 0)

                if file_exists do
                  state
                else
                  %{state | indexed_files: [{index, file} | state.indexed_files]}
                end
              end
            else
              state
            end

        {:reduce, reduce_n, files} ->
          reduce_completed = Map.has_key?(state.reduced_files, reduce_n)

          # the reduce file should not be completed, meaning it should not exist inside of reduced_files
          state =
            if Map.has_key?(state.busy_workers, pid) and not reduce_completed do
              if length(state.idle_workers) > 0 do
                [idle_worker | remaining_idle_workers] = state.idle_workers

                send(idle_worker, {:reduce, reduce_n, files})
                Process.send_after(self(), {:straggled_task, idle_worker, reduce_n, files}, 5000)

                %{
                  state
                  | busy_workers:
                      Map.put(state.busy_workers, idle_worker, {:reduce, reduce_n, files}),
                    idle_workers: remaining_idle_workers
                }
              else
                # No available idle wokers. Add file back to the front of reduced_files to be processed by the next available worker.
                %{
                  state
                  | reduce_n_files: Map.put(state.reduce_n_files, reduce_n, files)
                }
              end
            else
              state
            end

        _ ->
          state
      end
    else
      state
    end
  end
end
