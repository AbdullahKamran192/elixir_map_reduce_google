defmodule MasterIdleReduce do
  def handle(state, pid) do
    IO.puts("THIS SHOULD ONLY RUN AT THE END WHEN ALL MAP TASKS ARE COMPLETE!!!!!!")



    IO.inspect(state.reduce_n_files, label: "REDUCED N FILES: ")


    state
  end
end
