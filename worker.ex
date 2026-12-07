defmodule Worker do
  def init(mapf, reducef, hash, master) do

    File.mkdir_p!("intermediate_map")
    File.mkdir_p!("reduced_files")

    state = %{
      mapf: mapf,
      reducef: reducef,
      hash: hash,
      master: master
    }

    send(master, {:idle, self()})
    run(state)
  end

  def run(state) do
    state =
      receive do
        # Map task from the master
        {:map, n, file, nR} ->
          handle_worker_map_task(state, n, file, nR)

        # Reduce task from the master
        {:reduce, n, files} ->
          handle_worker_reduce_task(state, n, files)
      end

    run(state)
  end

  # WORKER MAP TASK

  def handle_worker_map_task(state, n, file, nR) do
    IO.puts("Got map task from master")
    IO.inspect(file, label: "file ")
    IO.inspect(n, label: "n ")
    IO.inspect(nR, label: "nR ")

    # ======================================================================

    {:ok, result} = File.read(file)
    output = state.mapf.(file, result)

    # output = state.mapf.("",file)

    # output = n.(file)

    IO.inspect(output, label: "THIS IS MY OUTPUT!!!")

    # sort the output
    sorted_output = Enum.sort(output)

    # File.write("intermediate_map/map_intermediate_#{n}_#{reduce_n}_#{self()}.txt", "")

    formatted_worker_pid = String.replace(inspect(self()), ["<", ">"], "")

    files_worked =
      Enum.reduce(sorted_output, %{}, fn {k, v}, acc ->
        reduce_n = state.hash.(k, nR)


        # If a file hasn't been written to, create a new file to write in, otherwise append to existing file
        clear_or_append_file =
          if Map.has_key?(acc, reduce_n) do
            :append
          else
            :write
          end

        #Each worker writes keys to intermediate file with this map n, reduce_n value and its own values
        # to ensure every workers intermediate data is kept seperate, incase worker fails and data needs to be deleted.
        File.write!(
          "intermediate_map/map_intermediate_#{n}_#{reduce_n}_#{formatted_worker_pid}.txt",
          inspect({k, v}, printable_limit: :infinity) <> "\n",
          [clear_or_append_file, create_parents: true]
        )

        Map.put(acc, reduce_n, [
          "intermediate_map/map_intermediate_#{n}_#{reduce_n}_#{formatted_worker_pid}.txt"
        ])
      end)

    IO.puts("THE FILE HAS BEEN CREATED!!!")

    IO.inspect(files_worked, label: "THESE FILES WRITTEN TO: ")

    # random_failure_chance = Enum.random(0..3)

    # if random_failure_chance == 0 do
    #   raise("oops")
    # end

    # if n == 1 do
    #   Process.sleep(6000)
    # end

    files =
      Enum.map(files_worked, fn {reduce_n, [filename]} ->
        {reduce_n, filename}
      end)

    send(state.master, {:map, self(), n, files})

    state
  end

  # WORKER REDUCE TASK

  defp handle_worker_reduce_task(state, reduce_n, files) do
    IO.puts("Got reduce task from master")

    # files is a list []
    all_files_content =
      Enum.flat_map(files, fn file ->
        file
        |> File.stream!()
        |> Enum.map(fn line ->
          {:ok, {k, v}} = Code.string_to_quoted(line)
          {k, v}
        end)
      end)

    IO.inspect(all_files_content, label: "ALL CONTENT READ IN THIS FILE: ")

    sorted_content = Enum.sort_by(all_files_content, fn {k, _v} -> k end)

    reduced_intermediate =
      Enum.reduce(sorted_content, [], fn {k, v}, acc ->
        case acc do
          [] ->
            [{k, [v]}]

          [{last_k, last_vs} | rest] when last_k == k ->
            [{last_k, [v | last_vs]} | rest]

          _ ->
            [{k, [v]} | acc]
        end
      end)

    final_output =
      Enum.map(reduced_intermediate, fn {k, v} ->
        {k, state.reducef.(k, v)}
      end)

    sorted_output = Enum.sort(final_output)

    sorted_output_final = Enum.to_list(sorted_output)

    formatted_worker_pid = String.replace(inspect(self()), ["<", ">"], "")

    # random_failure_chance = Enum.random(0..3)

    # if random_failure_chance == 0 do
    #   raise("oops")
    # end

    # Write the results to an output file

    filename = "reduced_files/reduced_file_#{reduce_n}_#{formatted_worker_pid}.txt"

    File.write!(filename, "", create_parents: true)

    Enum.each(sorted_output_final, fn {k, v} ->
      File.write!(
        filename,
        inspect({k, v}, printable_limit: :infinity) <> "\n",
        [:append]
      )
    end)


    # send results back to the master
    send(state.master, {:reduce, self(), reduce_n, filename})

    state
  end
end
