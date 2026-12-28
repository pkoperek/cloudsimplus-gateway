package pl.edu.agh.csg;

import com.google.gson.Gson;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static com.github.stefanbirkner.systemlambda.SystemLambda.withEnvironmentVariable;
import static org.junit.Assert.assertEquals;

public class KeepOneVmOfEachSizeTest {

    private static final String KEEP_ONE_VM_OF_EACH_SIZE = "KEEP_ONE_VM_OF_EACH_SIZE";
    private static final int NOTHING = 0;
    private static final int REMOVE_SMALL = 2;
    private static final int REMOVE_MEDIUM = 4;
    private static final int REMOVE_LARGE = 6;

    private final MultiSimulationEnvironment environment = new MultiSimulationEnvironment();
    private final Gson gson = new Gson();

    @Test
    public void testOnlySmallVmIsKeptByDefault() throws Exception {
        withEnvironmentVariable(KEEP_ONE_VM_OF_EACH_SIZE, null)
                .execute(() -> assertEquals(vms(1, 0, 0), vmsAfterRemovingTwoOfEachSize()));
    }

    @Test
    public void testOnlySmallVmIsKeptWhenDisabled() throws Exception {
        withEnvironmentVariable(KEEP_ONE_VM_OF_EACH_SIZE, "false")
                .execute(() -> assertEquals(vms(1, 0, 0), vmsAfterRemovingTwoOfEachSize()));
    }

    @Test
    public void testOneVmOfEachSizeIsKeptWhenEnabled() throws Exception {
        withEnvironmentVariable(KEEP_ONE_VM_OF_EACH_SIZE, "true")
                .execute(() -> assertEquals(vms(1, 1, 1), vmsAfterRemovingTwoOfEachSize()));
    }

    private Map<String, Long> vmsAfterRemovingTwoOfEachSize() {
        final Map<String, String> parameters = new HashMap<>();
        parameters.put(SimulationFactory.SOURCE_OF_JOBS_PARAMS_JOBS,
                gson.toJson(Arrays.asList(new CloudletDescriptor(1, 0, 100_000_000L, 1))));
        parameters.put(SimulationFactory.SIMULATION_SPEEDUP, "60");
        parameters.put(SimulationFactory.INITIAL_S_VM_COUNT, "2");
        parameters.put(SimulationFactory.INITIAL_M_VM_COUNT, "2");
        parameters.put(SimulationFactory.INITIAL_L_VM_COUNT, "2");

        final String id = environment.createSimulation(parameters);
        environment.reset(id);

        // the initial VMs have to be running before they can be removed
        SimulationStepResult result = environment.step(id, NOTHING);
        assertEquals(vms(2, 2, 2), parseVms(result));

        final int[] actions = {
                REMOVE_SMALL, REMOVE_SMALL, REMOVE_MEDIUM, REMOVE_MEDIUM, REMOVE_LARGE, REMOVE_LARGE};
        for (int action : actions) {
            result = environment.step(id, action);
        }
        environment.close(id);

        return parseVms(result);
    }

    private Map<String, Long> parseVms(SimulationStepResult result) {
        return gson.fromJson(result.getState(), SimulationState.class).getVms();
    }

    private static Map<String, Long> vms(long small, long medium, long large) {
        final Map<String, Long> counts = new HashMap<>();
        counts.put(CloudSimProxy.SMALL, small);
        counts.put(CloudSimProxy.MEDIUM, medium);
        counts.put(CloudSimProxy.LARGE, large);
        return counts;
    }
}
