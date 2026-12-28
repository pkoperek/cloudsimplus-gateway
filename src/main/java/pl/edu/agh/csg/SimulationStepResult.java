package pl.edu.agh.csg;

import com.google.gson.Gson;

import java.util.Arrays;

public class SimulationStepResult {

    private static final Gson gson = new Gson();

    private final boolean done;
    private final double[] obs;
    private final double reward;
    private final SimulationState state;

    public SimulationStepResult(boolean done, double[] obs, double reward, SimulationState state) {
        this.done = done;
        this.obs = obs;
        this.reward = reward;
        this.state = state;
    }

    public boolean isDone() {
        return done;
    }

    public double[] getObs() {
        return obs;
    }

    public double getReward() {
        return reward;
    }

    /**
     * @return JSON with {@link SimulationState} from the end of the step. After the last step of an episode the VMs
     * might be already gone, so their counts can be 0.
     */
    public String getState() {
        return gson.toJson(state);
    }

    @Override
    public String toString() {
        return "SimulationStepResult{" +
                "done=" + done +
                ", obs=" + Arrays.toString(obs) +
                ", reward=" + reward +
                '}';
    }
}
