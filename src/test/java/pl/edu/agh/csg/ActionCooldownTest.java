package pl.edu.agh.csg;

import com.google.gson.Gson;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static com.github.stefanbirkner.systemlambda.SystemLambda.withEnvironmentVariable;
import static org.junit.Assert.assertArrayEquals;

public class ActionCooldownTest {

    private static final int NOTHING = 0;
    private static final int REMOVE_SMALL = 2;
    private static final int REMOVE_LARGE = 6;
    private static final int AGGREGATED_REMOVE = 2;

    private final MultiSimulationEnvironment environment = new MultiSimulationEnvironment();

    // One step is 60s of the simulated time. We start with 10S, 1M, 0L = 24 cores
    private String createSimulation(String cooldownSeconds, boolean aggregatedActions) {
        Map<String, String> parameters = new HashMap<>();
        parameters.put(SimulationFactory.SOURCE_OF_JOBS_PARAMS_JOBS,
                new Gson().toJson(Arrays.asList(new CloudletDescriptor(1, 0, 100L * 60 * 10000, 1))));
        parameters.put(SimulationFactory.SIMULATION_SPEEDUP, "60");
        parameters.put(SimulationFactory.INITIAL_S_VM_COUNT, "10");
        parameters.put(SimulationFactory.INITIAL_L_VM_COUNT, "0");
        parameters.put(SimulationFactory.AGGREGATED_ACTIONS, String.valueOf(aggregatedActions));
        if (cooldownSeconds != null) {
            parameters.put(SimulationFactory.ACTION_COOLDOWN_SECONDS, cooldownSeconds);
        }
        return environment.createSimulation(parameters);
    }

    private long[] coresAfterActions(String simulationId, int... actions) {
        environment.reset(simulationId);
        final CloudSimProxy proxy = environment.retrieveValidSimulation(simulationId).getSimulation();
        return Arrays.stream(actions).mapToLong(action -> {
            environment.step(simulationId, action);
            return proxy.getNumberOfActiveCores();
        }).toArray();
    }

    @Test
    public void testNoCooldownByDefault() {
        final String id = createSimulation(null, false);
        assertArrayEquals(new long[]{22, 20, 18},
                coresAfterActions(id, REMOVE_SMALL, REMOVE_SMALL, REMOVE_SMALL));
    }

    @Test
    public void testDefaultCooldownIsTakenFromEnvironmentVariable() throws Exception {
        withEnvironmentVariable(SimulationFactory.ACTION_COOLDOWN_SECONDS, "120").execute(() -> {
            final String id = createSimulation(null, false);
            assertArrayEquals(new long[]{22, 22, 20},
                    coresAfterActions(id, REMOVE_SMALL, REMOVE_SMALL, REMOVE_SMALL));
        });
    }

    @Test
    public void testParameterOverridesEnvironmentVariable() throws Exception {
        withEnvironmentVariable(SimulationFactory.ACTION_COOLDOWN_SECONDS, "120").execute(() -> {
            final String id = createSimulation("0", false);
            assertArrayEquals(new long[]{22, 20, 18},
                    coresAfterActions(id, REMOVE_SMALL, REMOVE_SMALL, REMOVE_SMALL));
        });
    }

    @Test
    public void testActionsIgnoredDuringCooldownAndResetClearsIt() {
        final String id = createSimulation("180", false);
        final long[] expected = {22, 22, 22, 20, 20};
        final int[] actions = {REMOVE_SMALL, REMOVE_SMALL, REMOVE_SMALL, REMOVE_SMALL, REMOVE_SMALL};

        assertArrayEquals(expected, coresAfterActions(id, actions));
        // the previous episode ended in the middle of a cooldown
        assertArrayEquals(expected, coresAfterActions(id, actions));
    }

    @Test
    public void testCooldownIsRoundedUpToFullSteps() {
        final String id = createSimulation("61", false);
        assertArrayEquals(new long[]{22, 22, 20},
                coresAfterActions(id, REMOVE_SMALL, REMOVE_SMALL, REMOVE_SMALL));
    }

    @Test
    public void testActionsWithoutEffectDoNotStartCooldown() {
        final String id = createSimulation("180", false);
        // there are no large VMs to remove
        assertArrayEquals(new long[]{24, 24, 22},
                coresAfterActions(id, NOTHING, REMOVE_LARGE, REMOVE_SMALL));
    }

    @Test
    public void testAggregatedActionIsAppliedAsAWhole() {
        final String id = createSimulation("120", true);
        // first removal: 1S + 1M, the next one: 1S
        assertArrayEquals(new long[]{18, 18, 16},
                coresAfterActions(id, AGGREGATED_REMOVE, AGGREGATED_REMOVE, AGGREGATED_REMOVE));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testNegativeCooldownIsRejected() {
        createSimulation("-1", false);
    }
}
