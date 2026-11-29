defmodule WorkerMapTask do
  def handle(state, n, file, nR) do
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

        clear_or_append_file =
          if Map.has_key?(acc, reduce_n) do
            :append
          else
            :write
          end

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

    files = Enum.map(files_worked, fn {reduce_n, [filename]} ->
      {reduce_n, filename}
    end)


    send(state.master, {:map, self(), n, files})

    # Should the worker make sure the work was sent back to the master correctly before telling the master it's idle.
    send(state.master, {:idle, self()})

    state
  end
end
