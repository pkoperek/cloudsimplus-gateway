package pl.edu.agh.csg;

import com.google.gson.Gson;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class JobGroupsTest {

    private static final int MAX_STEPS = 500;
    private static final long MIPS = 10000;

    private final MultiSimulationEnvironment environment = new MultiSimulationEnvironment();
    private final Gson gson = new Gson();

    @Test
    public void testGroupIsZeroWhenMissingInJson() {
        final CloudletDescriptor descriptor = gson.fromJson(
                "{\"jobId\": 1, \"submissionDelay\": 2, \"mi\": 3, \"numberOfCores\": 4}", CloudletDescriptor.class);

        assertEquals(new CloudletDescriptor(1, 2, 3, 4, 0), descriptor);
        assertEquals(new CloudletDescriptor(1, 2, 3, 4), descriptor);
    }

    @Test
    public void testGroupStartsAfterThePreviousOneIsFinished() {
        // groups are given out of order and have gaps in the numbering
        final String id = create("1",
                new CloudletDescriptor(2, 0, 10 * MIPS, 1, 7),
                new CloudletDescriptor(1, 0, 20 * MIPS, 1, 3));
        environment.reset(id);

        while (proxy(id).getFinishedCount() == 0) {
            assertEquals("only the first group can be submitted", 1, proxy(id).getSubmittedJobsCount());
            assertFalse(environment.step(id, 0).isDone());
        }
        final double firstFinished = environment.clock(id);
        assertTrue("20s job finished at " + firstFinished, firstFinished >= 20 && firstFinished <= 23);

        final double end = runUntilDone(id);
        assertEquals(2, proxy(id).getFinishedCount());
        assertEquals("the second job takes 10s", 10, end - firstFinished, 2.0);
    }

    @Test
    public void testSubmissionDelayIsRelativeToTheStartOfTheGroup() {
        // the delay is much longer than the leftover events of the first group: the simulation can't die in between
        final String id = create("1",
                new CloudletDescriptor(1, 0, 10 * MIPS, 1, 0),
                new CloudletDescriptor(2, 100, 10 * MIPS, 1, 1));
        environment.reset(id);

        while (proxy(id).getFinishedCount() == 0) {
            assertFalse(environment.step(id, 0).isDone());
        }
        final double firstFinished = environment.clock(id);

        while (proxy(id).getSubmittedJobsCount() == 1) {
            assertFalse(environment.step(id, 0).isDone());
        }
        assertEquals(100, environment.clock(id) - firstFinished, 2.0);

        runUntilDone(id);
        assertEquals(2, proxy(id).getFinishedCount());
    }

    @Test
    public void testSplittingAndSpeedUpKeepGroups() {
        // 4 cores -> 4 parts per job, speedup 10 -> each part takes 10s, the second group is delayed by 5s
        final String id = create("10",
                new CloudletDescriptor(1, 0, 4 * 100 * MIPS, 4, 0),
                new CloudletDescriptor(2, 50, 4 * 100 * MIPS, 4, 1));
        environment.reset(id);

        while (proxy(id).getFinishedCount() < 4) {
            assertEquals(4, proxy(id).getSubmittedJobsCount());
            assertFalse(environment.step(id, 0).isDone());
        }
        final double firstFinished = environment.clock(id);
        final double end = runUntilDone(id);

        assertEquals(8, proxy(id).getFinishedCount());
        assertEquals(15, end - firstFinished, 2.5);
    }

    @Test
    public void testManyGroupsAndReset() {
        final CloudletDescriptor[] jobs = new CloudletDescriptor[20];
        for (int i = 0; i < jobs.length; i++) {
            jobs[i] = new CloudletDescriptor(i, 0, 5 * MIPS, 1, i);
        }
        final String id = create("1", jobs);

        environment.reset(id);
        final double firstEpisode = runUntilDone(id);
        assertEquals(20, proxy(id).getFinishedCount());
        assertTrue("groups can't overlap: " + firstEpisode, firstEpisode >= 20 * 5);

        environment.reset(id);
        assertEquals(1, proxy(id).getSubmittedJobsCount());
        assertEquals(firstEpisode, runUntilDone(id), 0.0001);
        assertEquals(20, proxy(id).getFinishedCount());
    }

    @Test
    public void testRemovingVmsDoesNotLoseGroupedJobs() {
        final CloudletDescriptor[] jobs = new CloudletDescriptor[60];
        for (int i = 0; i < jobs.length; i++) {
            jobs[i] = new CloudletDescriptor(i, i % 20, 10 * MIPS, 1, i / 20);
        }
        final String id = create("1", jobs);
        environment.reset(id);

        boolean done = false;
        for (int i = 0; i < MAX_STEPS && !done; i++) {
            // add and remove small VMs all the time
            done = environment.step(id, 1 + i % 2).isDone();
            final int finished = proxy(id).getFinishedCount();
            assertTrue(proxy(id).getSubmittedJobsCount() <= (finished / 20 + 1) * 20);
        }
        assertTrue(done);
        assertEquals(60, proxy(id).getFinishedCount());
    }

    private double runUntilDone(String id) {
        for (int i = 0; i < MAX_STEPS; i++) {
            if (environment.step(id, 0).isDone()) {
                return environment.clock(id);
            }
        }
        throw new AssertionError("Simulation not finished in " + MAX_STEPS + " steps");
    }

    private CloudSimProxy proxy(String id) {
        return environment.retrieveValidSimulation(id).getSimulation();
    }

    private String create(String speedUp, CloudletDescriptor... jobs) {
        final List<CloudletDescriptor> jobsList = Arrays.asList(jobs);
        final Map<String, String> parameters = new HashMap<>();
        parameters.put(SimulationFactory.INITIAL_S_VM_COUNT, "2");
        parameters.put(SimulationFactory.SIMULATION_SPEEDUP, speedUp);
        parameters.put(SimulationFactory.SOURCE_OF_JOBS_PARAMS_JOBS, gson.toJson(jobsList));
        return environment.createSimulation(parameters);
    }
}
