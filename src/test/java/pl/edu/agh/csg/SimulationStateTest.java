package pl.edu.agh.csg;

import com.google.gson.Gson;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class SimulationStateTest {

    private static final int MAX_STEPS = 100;
    private static final long MIPS = 10000;
    private static final double SPEEDUP = 60;
    // jobs are submitted once the step in which they are due is over
    private static final double TOLERANCE = 3 * SPEEDUP;

    private final MultiSimulationEnvironment environment = new MultiSimulationEnvironment();
    private final Gson gson = new Gson();
    private SimulationStepResult lastResult;

    @Test
    public void testInitialVmsAndCores() {
        final String id = create(new CloudletDescriptor(1, 0, 600 * MIPS, 1));
        environment.reset(id);
        step(id, 0);

        final SimulationState state = state();
        assertEquals(environment.clock(id) * SPEEDUP, state.getClock(), 0.001);
        assertEquals(vms(2, 1, 1), state.getVms());
        assertEquals(vms(4, 4, 8), state.getCores());
    }

    @Test
    public void testJobLifecycleInSimulatedSeconds() {
        // the second group is known only after the first one is finished
        final String id = create(
                new CloudletDescriptor(1, 0, 600 * MIPS, 1, 0),
                new CloudletDescriptor(2, 300, 1200 * MIPS, 1, 1));
        environment.reset(id);

        step(id, 0);
        step(id, 0);
        step(id, 0);
        SimulationState state = state();
        assertEquals(1, state.getJobs().size());
        final SimulationState.Job running = state.getJobs().get(0);
        assertEquals(1, running.getId());
        assertNotNull(running.getStarted());
        assertNull(running.getFinished());
        assertEquals(600 * MIPS, running.getMi());
        assertEquals(1, running.getNumberOfCores());

        runUntilDone(id);
        state = state();
        assertEquals(2, state.getJobs().size());
        final SimulationState.Job first = state.getJobs().get(0);
        final SimulationState.Job second = state.getJobs().get(1);
        assertEquals(600, first.getFinished() - first.getStarted(), TOLERANCE);
        assertEquals(1200, second.getFinished() - second.getStarted(), TOLERANCE);
        assertEquals(300, second.getSubmitted() - first.getFinished(), TOLERANCE);
        assertTrue(second.getStarted() >= second.getSubmitted());
        assertTrue(second.getFinished() <= state.getClock());
    }

    @Test
    public void testWaitingJobsAreNotStarted() {
        // 16 cores available in total
        final CloudletDescriptor[] jobs = new CloudletDescriptor[20];
        for (int i = 0; i < jobs.length; i++) {
            jobs[i] = new CloudletDescriptor(i, 0, 600 * MIPS, 1);
        }
        final String id = create(jobs);
        environment.reset(id);
        step(id, 0);
        step(id, 0);
        step(id, 0);

        final SimulationState state = state();
        assertEquals(20, state.getJobs().size());
        assertEquals(16, state.getJobs().stream().filter(j -> j.getStarted() != null).count());

        runUntilDone(id);
        assertEquals(20, state().getJobs().stream().filter(j -> j.getFinished() != null).count());
    }

    @Test
    public void testRemovedVmIsNotCounted() {
        final String id = create(new CloudletDescriptor(1, 0, 6000 * MIPS, 1));
        environment.reset(id);
        step(id, 0);
        step(id, 2);

        assertEquals(vms(1, 1, 1), state().getVms());
        assertEquals(vms(2, 4, 8), state().getCores());
    }

    @Test
    public void testStateDoesNotChangeInTheNextSteps() {
        final String id = create(new CloudletDescriptor(1, 0, 600 * MIPS, 1));
        environment.reset(id);
        final SimulationStepResult result = environment.step(id, 0);
        final String before = result.getState();

        runUntilDone(id);
        assertEquals(before, result.getState());
    }

    private SimulationStepResult step(String id, int action) {
        lastResult = environment.step(id, action);
        return lastResult;
    }

    private SimulationState state() {
        return gson.fromJson(lastResult.getState(), SimulationState.class);
    }

    private static Map<String, Long> vms(long small, long medium, long large) {
        final Map<String, Long> counts = new HashMap<>();
        counts.put(CloudSimProxy.SMALL, small);
        counts.put(CloudSimProxy.MEDIUM, medium);
        counts.put(CloudSimProxy.LARGE, large);
        return counts;
    }

    private void runUntilDone(String id) {
        for (int i = 0; i < MAX_STEPS; i++) {
            if (step(id, 0).isDone()) {
                return;
            }
        }
        throw new AssertionError("Simulation not finished in " + MAX_STEPS + " steps");
    }

    private String create(CloudletDescriptor... jobs) {
        final Map<String, String> parameters = new HashMap<>();
        parameters.put(SimulationFactory.INITIAL_S_VM_COUNT, "2");
        parameters.put(SimulationFactory.SIMULATION_SPEEDUP, String.valueOf(SPEEDUP));
        parameters.put(SimulationFactory.SOURCE_OF_JOBS_PARAMS_JOBS, gson.toJson(Arrays.asList(jobs)));
        return environment.createSimulation(parameters);
    }
}
