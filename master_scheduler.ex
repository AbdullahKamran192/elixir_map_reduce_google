defmodule MasterScheduler do
  def assignWork(state) do
    # if work is available (file exists in indexed_files) and worker is available. Assign work

    if length(state.idle_workers) > 0 do
      [available_worker_pid | remaining_idle_workers] = state.idle_workers

      if Map.has_key?(state.busy_workers, available_worker_pid) do
        # this worker has already been assigned worked. return state, call the function again and fetch the next worker.
        state = %{state | idle_workers: remaining_idle_workers}
        assignWork(state)
      else
        # check if it's map phase or reduce phase.
        map_phase_complete =
          Enum.all?(state.original_indexed_files, fn {index, _file} ->
            Map.has_key?(state.mapped_files, index)
          end)

        if not map_phase_complete do
          # Map Phase: So Scheduler assigns map work

          if length(state.indexed_files) > 0 do
            [{index, file} | tail] = state.indexed_files

            send(available_worker_pid, {:map, index, file, state.nR})
            Process.send_after(self(), {:straggled_task, available_worker_pid, index, file}, 5000)

            state = %{
              state
              | indexed_files: tail,
                busy_workers:
                  Map.put(state.busy_workers, available_worker_pid, {:map, index, file}),
                idle_workers: remaining_idle_workers
            }

            assignWork(state)
          else
            state
          end
        else
          # Reduce Phase: So scheduler assigns reduce work.

          IO.inspect(state.reduce_n_files, label: "REDUCE N FILES: ")

          if map_size(state.reduce_n_files) > 0 do
            {r, intermediate_files_list} = Enum.at(state.reduce_n_files, 0)

            IO.puts("#{r} will receive the intermediate_files_list #{inspect(intermediate_files_list)}")

            send(available_worker_pid, {:reduce, r, intermediate_files_list})
            Process.send_after(self(), {:straggled_task, available_worker_pid, r, intermediate_files_list}, 5000)


            state = %{
              state
              | reduce_n_files: Map.delete(state.reduce_n_files, r),
              busy_workers:
                  Map.put(state.busy_workers, available_worker_pid, {:reduce, r, intermediate_files_list}),
                idle_workers: remaining_idle_workers
            }

            assignWork(state)
          else
            # no reduce work avaialble
            state
          end
        end
      end
    else
      state
    end
  end
end
