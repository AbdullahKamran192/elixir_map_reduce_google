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
end
