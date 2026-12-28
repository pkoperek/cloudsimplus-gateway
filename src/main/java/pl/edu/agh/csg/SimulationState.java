package pl.edu.agh.csg;

import java.util.List;
import java.util.Map;

/**
 * Snapshot of the simulated infrastructure, serialized to JSON.
 *
 * All times are in seconds of the simulated (i.e. not sped up) time, counted from the start of the episode.
 */
public class SimulationState {

    private final double clock;
    // running VMs only: the ones which are still booting are not included
    private final Map<String, Long> vms;
    private final Map<String, Long> cores;
    private final List<Job> jobs;

    public SimulationState(double clock, Map<String, Long> vms, Map<String, Long> cores, List<Job> jobs) {
        this.clock = clock;
        this.vms = vms;
        this.cores = cores;
        this.jobs = jobs;
    }

    public double getClock() {
        return clock;
    }

    public Map<String, Long> getVms() {
        return vms;
    }

    public Map<String, Long> getCores() {
        return cores;
    }

    public List<Job> getJobs() {
        return jobs;
    }

    public static class Job {
        private final long id;
        private final double submitted;
        // null (missing in JSON) when the job waits in the queue, also after being moved from a removed VM
        private final Double started;
        // null (missing in JSON) until the job is finished
        private final Double finished;
        private final long mi;
        private final long numberOfCores;

        public Job(long id, double submitted, Double started, Double finished, long mi, long numberOfCores) {
            this.id = id;
            this.submitted = submitted;
            this.started = started;
            this.finished = finished;
            this.mi = mi;
            this.numberOfCores = numberOfCores;
        }

        public long getId() {
            return id;
        }

        public double getSubmitted() {
            return submitted;
        }

        public Double getStarted() {
            return started;
        }

        public Double getFinished() {
            return finished;
        }

        public long getMi() {
            return mi;
        }

        public long getNumberOfCores() {
            return numberOfCores;
        }
    }
}
