defmodule Master do
  def start(files, nR) do
    spawn(Master, :init, [files, nR, self()])
  end

  def wait_until_done() do
    receive do
      m -> m
    end
  end

  def init(files, nR, parent) do
    # my code
    IO.inspect(files, label: "INSPECTING FILES WITHIN Master.init()")

    indexed_files =
      Enum.with_index(files, fn element, index ->
        {index, element}
      end)

    IO.inspect(indexed_files, label: "INDEXED FILES")

    list_to_nR = for n <- 0..(nR - 1), do: n

    state = %{
      parent: parent,
      indexed_files: indexed_files,
      original_indexed_files: indexed_files,
      nR: nR,
      mapped_files: %{},
      reduced_files: %{},
      busy_workers: %{},
      monitored_workers: %{},
      idle_workers: [],
      reduce_n_files: Map.from_keys(list_to_nR, [])
    }

    run(state)
  end

  def run(state) do
    state =
      receive do
        # idle worker handshake
        {:idle, pid} ->
          handle_master_idle(state, pid)

        # map worker completes
        {:map, pid, n, files} ->
          handle_master_map_complete(state, pid, n, files)

        # reduce worker completes
        {:reduce, pid, n, file} ->
          handle_master_reduce_complete(state, pid, n, file)

        # failed worker
        {:DOWN, _, :process, pid, reason} ->
          handle_master_down(state, pid, reason)

        {:straggled_task, pid, n, file} ->
          handle_master_straggler(state, pid, n, file)
      end

    if map_size(state.reduced_files) == state.nR do
      # All files have been reduced (suggests also that all files have been mapped). Send files back to the caller
      filenames =
        Enum.map(0..(state.nR - 1), fn r ->
          Map.get(state.reduced_files, r)
        end)

      send(state.parent, {:done, filenames})
    else
      # Map/Reduce work still remains
      IO.inspect(state.idle_workers, label: "IDLE WORKERS BEFORE SCHEDULER: ")
      state = scheduler_assign_work(state)
      run(state)
    end
  end

  # MASTER IDLE

  defp handle_master_idle(state, pid) do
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

    if Map.has_key?(state.busy_workers, pid) or Enum.member?(state.idle_workers, pid) do
      # Worker is alreadying inside busy_workers or already in the idle_workers.
      state
    else
      state = %{
        state
        | idle_workers: [pid | state.idle_workers]
      }
    end
  end

  # MASTER SCHEDULER

  defp scheduler_assign_work(state) do
    # if work is available (file exists in indexed_files) and worker is available. Assign work

    if length(state.idle_workers) > 0 do
      [available_worker_pid | remaining_idle_workers] = state.idle_workers

      if Map.has_key?(state.busy_workers, available_worker_pid) do
        # this worker has already been assigned worked. return state, call the function again and fetch the next worker.
        state = %{state | idle_workers: remaining_idle_workers}
        scheduler_assign_work(state)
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

            scheduler_assign_work(state)
          else
            state
          end
        else
          # Reduce Phase: So scheduler assigns reduce work.

          IO.inspect(state.reduce_n_files, label: "REDUCE N FILES: ")

          if map_size(state.reduce_n_files) > 0 do
            {r, intermediate_files_list} = Enum.at(state.reduce_n_files, 0)

            IO.puts(
              "#{r} will receive the intermediate_files_list #{inspect(intermediate_files_list)}"
            )

            send(available_worker_pid, {:reduce, r, intermediate_files_list})

            Process.send_after(
              self(),
              {:straggled_task, available_worker_pid, r, intermediate_files_list},
              5000
            )

            state = %{
              state
              | reduce_n_files: Map.delete(state.reduce_n_files, r),
                busy_workers:
                  Map.put(
                    state.busy_workers,
                    available_worker_pid,
                    {:reduce, r, intermediate_files_list}
                  ),
                idle_workers: remaining_idle_workers
            }

            scheduler_assign_work(state)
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

  # MASTER STRAGGLED

  defp handle_master_straggler(state, pid, index, file) do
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

  # MASTER MAP COMPLETE

  defp handle_master_map_complete(state, pid, n, files) do
    # IO.puts("Got map task complete from worker #{inspect(pid)}, n is #{n}. next inspect the file")

    # IO.inspect(files, label: "The received files: ")

    {{:map, n, file}, remaining_busy_workers} = Map.pop(state.busy_workers, pid)

    file_already_completed = Map.has_key?(state.mapped_files, n)

    state =
      if not file_already_completed do
        # This is the first worker to complete the file(split).

        updated_reduce_n_files =
          Enum.reduce(files, state.reduce_n_files, fn {reduce_n, filename}, acc ->
            Map.update!(acc, reduce_n, fn filenames ->
              [filename | filenames]
            end)
          end)

        %{
          state
          | # Add the split file to mapped_files.
            mapped_files: Map.put(state.mapped_files, n, file),
            indexed_files: List.keydelete(state.indexed_files, n, 0),
            # removed this worker from busy_workers
            busy_workers: remaining_busy_workers,
            # Added this worker back to the idle_workers.
            idle_workers: [pid | state.idle_workers],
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

    # IO.inspect(state.idle_workers, label: "IDLE WORKERS AFTER COMPLETE: ")

    state
  end

  # MASTER REDUCE COMPLETE

  defp handle_master_reduce_complete(state, pid, n, file) do
    IO.puts("Got reduce task complete from worker #{inspect(pid)}")

    updated_idle_workers =
      if Enum.member?(state.idle_workers, pid) do
        state.idle_workers
      else
        [pid | state.idle_workers]
      end

    # IO.inspect(state.reduced_files, label: "THIS IS REDUCED FILES: ")

    %{
      state
      | reduced_files: Map.put_new(state.reduced_files, n, file),
        reduce_n_files: Map.delete(state.reduce_n_files, n),
        busy_workers: Map.delete(state.busy_workers, pid),
        idle_workers: updated_idle_workers
    }
  end

  # MASTER DOWN

  defp handle_master_down(state, pid, reason) do
    IO.puts("worker #{inspect(pid)} is down")

    # If worker (pid) is down. we should check what in busy_workers list what file this worker was working on
    # and add the file back to the indexed_files and assign it to another worker.
    # Also i should delete intermediate files that belonged to that failed process and failed map task n. e.g. map_intermeidate_0_0_#PID0.140.0.txt and map_intermeidate_0_2_#PID0.140.0.txt

    IO.puts(
      "THIS IS WHAT BUSY WORKERS LOOKS LIKE WHEN TASK FAILED: #{inspect(state.busy_workers)}"
    )

    IO.puts("#{inspect(pid)} FAILED, we need to remove it from busy workers ")

    {task, updated_busy_workers} = Map.pop(state.busy_workers, pid)

    state = %{
      state
      | busy_workers: updated_busy_workers,
        idle_workers: List.delete(state.idle_workers, pid),
        monitored_workers: Map.delete(state.monitored_workers, pid)
    }

    case task do
      {:map, index, file} ->
        completed = Map.has_key?(state.mapped_files, index)

        state =
          if completed do
            state
          else
            formatted_worker_pid = String.replace(inspect(pid), ["<", ">"], "")

            # iterate through all nR, with the same failed task index and PID, and delete all such files that exist.
            up_to = state.nR - 1

            Enum.map(0..up_to, fn reduce_n ->
              {:ok, removed_file} =
                File.rm_rf(
                  "intermediate_map/map_intermediate_#{index}_#{reduce_n}_#{formatted_worker_pid}.txt"
                )

              IO.puts("Process #{inspect(pid)} removed the file #{removed_file}")
            end)

            # Remove the failed process(worker) from the busy_workers
            state = %{
              state
              | busy_workers: updated_busy_workers
            }

            # Next  and add the orignal file back to the indexed_files.
            # Try reassigning the work if idle_workers available
            state =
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
                # No available idle workers. # Only add file back to indexed_files, if it has not already been added by the receive straggler code.
                file_exists = List.keymember?(state.indexed_files, index, 0)

                if not file_exists do
                  %{
                    state
                    | indexed_files: [{index, file} | state.indexed_files]
                  }
                else
                  state
                end
              end
          end

      {:reduce, reduce_n, files} ->
        IO.puts("Worker down reduce failure. Assign work to someone else.")

        reduce_completed = Map.has_key?(state.reduced_files, reduce_n)

        state =
          if reduce_completed do
            state
          else
            formatted_worker_pid = String.replace(inspect(pid), ["<", ">"], "")

            # Delete reduce file belonging to same PID and delete all such files that exist

            {:ok, _removed_file} =
              File.rm_rf("reduced_files/reduced_file_#{reduce_n}_#{formatted_worker_pid}.txt")

            # Remove the failed process(worker) from the busy_workers
            state = %{
              state
              | busy_workers: updated_busy_workers
            }

            # Next add the original file back to the reduce_n_files
            # Try reassigning the work if idle_workers available
            state =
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
                # No available idle workers. # Only add file back to the reduce_n_files if the straggler has not already added idle worker back.
                file_exists = Map.has_key?(state.reduce_n_files, reduce_n)

                if not file_exists do
                  %{
                    state
                    | reduce_n_files: Map.put(state.reduce_n_files, reduce_n, files)
                  }
                else
                  state
                end
              end
          end

        state

      nil ->
        state
    end
  end
end
