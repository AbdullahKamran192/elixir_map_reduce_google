defmodule WorkerReduceTask do
  def handle(state, reduce_n, files) do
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

    send(state.master, {:reduce, self(), reduce_n, filename})

    state
  end
end
