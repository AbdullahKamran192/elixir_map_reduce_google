defmodule MasterMapComplete do
  def handle(state, pid, n, files) do
    #IO.puts("Got map task complete from worker #{inspect(pid)}, n is #{n}. next inspect the file")

    #IO.inspect(files, label: "The received files: ")

    {{:map, n, file}, remaining_busy_workers} = Map.pop(state.busy_workers, pid)

    file_already_completed = Map.has_key?(state.mapped_files, n)

    state =
      if not file_already_completed do
        # This is the first worker to complete the file(split).

        #Append the received files to the reduce_n_files. where the reduce_n keys match up.

        updated_reduce_n_files = Map.merge(state.reduce_n_files, files, fn _k, v1, v2 ->
          v1 ++ v2
        end)



        # IMPORTANT POINT
        # Every task that finishes the file first will check if all mapped files complete ot not.
        # The final worker to complete the final file, when he checks if all original files are mapped files.
        # Then the master wakes up all idle_workers and assigns them the new tasks, which will be reduce tasks.




        %{
          state
          | mapped_files: Map.put(state.mapped_files, n, file), # Add the split file to mapped_files.
            busy_workers: remaining_busy_workers, # removed this worker from busy_workers
            idle_workers: [pid | state.idle_workers], # Added this worker back to the idle_workers.
            reduce_n_files: updated_reduce_n_files
        }
      else
        # This file is already completed by earlier worker. Received Duplicate.
        # So, ignore the file, remove the worker from busy_workers and add to idle_workers.
        %{
          state
          | busy_workers: remaining_busy_workers,
            idle_workers: [pid | state.idle_workers]
        }
      end

    # IO.inspect(state.indexed_files, label: "AFTER POPPING: ")

    # IO.inspect(state.mapped_files, label: "Mapped files: ")
    # IO.inspect(state.busy_workers, label: "busy_workers updated: ")

    IO.inspect(state.idle_workers, label: "IDLE WORKERS AFTER COMPLETE: ")

    state
  end
end
