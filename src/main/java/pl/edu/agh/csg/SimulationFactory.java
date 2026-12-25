package pl.edu.agh.csg;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import org.apache.commons.lang3.NotImplementedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static pl.edu.agh.csg.Defaults.withDefault;

public class SimulationFactory {

    private static final Logger logger = LoggerFactory.getLogger(SimulationFactory.class.getName());
    private static final Type cloudletDescriptors = new TypeToken<List<CloudletDescriptor>>() {}.getType();

    public static final String SPLIT_LARGE_JOBS = "SPLIT_LARGE_JOBS";
    public static final String SPLIT_LARGE_JOBS_DEFAULT = "true";

    public static final String QUEUE_WAIT_PENALTY = "QUEUE_WAIT_PENALTY";
    public static final String QUEUE_WAIT_PENALTY_DEFAULT = "0.00001";

    public static final String SIMULATION_SPEEDUP = "SIMULATION_SPEEDUP";
    public static final String SIMULATION_SPEEDUP_DEFAULT = "1.0";

    public static final String INITIAL_L_VM_COUNT = "INITIAL_L_VM_COUNT";
    public static final String INITIAL_M_VM_COUNT = "INITIAL_M_VM_COUNT";
    public static final String INITIAL_S_VM_COUNT = "INITIAL_S_VM_COUNT";
    public static final String INITIAL_VM_COUNT_DEFAULT = "1";

    public static final String SOURCE_OF_JOBS_PARAMS = "PARAMS";
    public static final String SOURCE_OF_JOBS_PARAMS_JOBS = "JOBS";
    public static final String SOURCE_OF_JOBS_FILE = "FILE";
    public static final String SOURCE_OF_JOBS_DATABASE = "DB";
    public static final String SOURCE_OF_JOBS = "SOURCE_OF_JOBS";
    public static final String SOURCE_OF_JOBS_DEFAULT = SOURCE_OF_JOBS_PARAMS;

    public  static final String AGGREGATED_ACTIONS = "AGGREGATED_ACTIONS";
    private static final String AGGREGATED_ACTIONS_DEFAULT = "false";

    // Minimal time (in seconds of the simulated, i.e. not sped up, time) between two scaling actions.
    // Simulation parameter takes precedence over the environment variable with the same name.
    public static final String ACTION_COOLDOWN_SECONDS = "ACTION_COOLDOWN_SECONDS";
    public static final String ACTION_COOLDOWN_SECONDS_DEFAULT = "0";

    private static final Gson gson = new Gson();

    private int created = 0;

    public synchronized WrappedSimulation create(Map<String, String> maybeParameters) {
        String identifier = "Sim" + created;
        this.created++;

        // get number of initial vms in
        final String initialSVmCountStr = maybeParameters.getOrDefault(INITIAL_S_VM_COUNT, INITIAL_VM_COUNT_DEFAULT);
        final int initialSVmCount = Integer.parseInt(initialSVmCountStr);
        final String initialMVmCountStr = maybeParameters.getOrDefault(INITIAL_M_VM_COUNT, INITIAL_VM_COUNT_DEFAULT);
        final int initialMVmCount = Integer.parseInt(initialMVmCountStr);
        final String initialLVmCountStr = maybeParameters.getOrDefault(INITIAL_L_VM_COUNT, INITIAL_VM_COUNT_DEFAULT);
        final int initialLVmCount = Integer.parseInt(initialLVmCountStr);

        final String simulationSpeedUpStr = maybeParameters.getOrDefault(SIMULATION_SPEEDUP, SIMULATION_SPEEDUP_DEFAULT);
        final double simulationSpeedUp = Double.valueOf(simulationSpeedUpStr);

        final String sourceOfJobs = maybeParameters.getOrDefault(SOURCE_OF_JOBS, SOURCE_OF_JOBS_DEFAULT);

        final String queueWaitPenaltyStr = maybeParameters.getOrDefault(QUEUE_WAIT_PENALTY, QUEUE_WAIT_PENALTY_DEFAULT);
        final double queueWaitPenalty = Double.valueOf(queueWaitPenaltyStr);

        final String splitLargeJobsStr = maybeParameters.getOrDefault(SPLIT_LARGE_JOBS, SPLIT_LARGE_JOBS_DEFAULT);
        final boolean splitLargeJobs = Boolean.valueOf(splitLargeJobsStr.toLowerCase());

        final String aggregatedActionsStr = maybeParameters.getOrDefault(AGGREGATED_ACTIONS, AGGREGATED_ACTIONS_DEFAULT);
        final boolean aggregatedActions = Boolean.valueOf(aggregatedActionsStr.toLowerCase());

        final String actionCooldownSecondsStr = maybeParameters.getOrDefault(
                ACTION_COOLDOWN_SECONDS,
                withDefault(ACTION_COOLDOWN_SECONDS, ACTION_COOLDOWN_SECONDS_DEFAULT));
        final double actionCooldownSeconds = Double.parseDouble(actionCooldownSecondsStr);

        logger.info("Simulation parameters: ");
        logger.info("-> initialSVmCount: " + initialSVmCount);
        logger.info("-> initialMVmCount: " + initialMVmCount);
        logger.info("-> initialLVmCount: " + initialLVmCount);
        logger.info("-> simulationSpeedUp: " + simulationSpeedUp);
        logger.info("-> queueWaitPenalty: " + queueWaitPenalty);
        logger.info("-> splitLargeJobs: " + splitLargeJobs);
        logger.info("-> aggregatedActions: " + aggregatedActions);
        logger.info("-> actionCooldownSeconds: " + actionCooldownSeconds);

        final List<CloudletDescriptor> jobs;

        switch (sourceOfJobs) {
            case SOURCE_OF_JOBS_DATABASE:
                jobs = loadJobsFromDatabase(maybeParameters);
                break;
            case SOURCE_OF_JOBS_FILE:
                jobs = loadJobsFromFile(maybeParameters);
                break;
            case SOURCE_OF_JOBS_PARAMS:
                // fall-through
            default:
                jobs = loadJobsFromParams(maybeParameters, simulationSpeedUp);
        }

        final SimulationSettings settings = new SimulationSettings();
        logger.info("Simulation settings dump");
        logger.info(settings.toString());

        final List<CloudletDescriptor> splitted;
        if(splitLargeJobs) {
            logger.info("Splitting large jobs");
            splitted = splitLargeJobs(jobs, settings);
        } else {
            logger.info("Not applying the splitting algorithm - using raw jobs");
            splitted = jobs;
        }

        return new WrappedSimulation(
                settings,
                identifier,
                new HashMap<String, Integer>() {{
                    this.put(CloudSimProxy.SMALL, initialSVmCount);
                    this.put(CloudSimProxy.MEDIUM, initialMVmCount);
                    this.put(CloudSimProxy.LARGE, initialLVmCount);
                }},
                simulationSpeedUp,
                queueWaitPenalty,
                splitted,
                aggregatedActions,
                actionCooldownSeconds
        );
    }

    private List<CloudletDescriptor> splitLargeJobs(List<CloudletDescriptor> jobs, SimulationSettings settings) {
        // There is a bug in CloudletSchedulerAbstract:cloudletExecutedInstructionsForTimeSpan
        // The bug is that we take into the account only a single core of a PE
        // when we calculate the available MIPS per cloudlet. So we artificially limit
        // the parallelism to 1 core per task even if there is nothing else to process.
        // (in practice the cloudlet blocks two cores, but uses only one! so the
        // processing time is 2x of what is expected).
        //final int hostPeCnt = (int) settings.getBasicVmPeCnt();
        final int hostPeCnt = 1;

        // ids have to be unique: start after the highest one used in the input
        int splittedId = jobs.stream().mapToInt(CloudletDescriptor::getJobId).max().orElse(-1) + 1;

        List<CloudletDescriptor> splitted = new ArrayList<>();
        for(CloudletDescriptor cloudletDescriptor : jobs) {
            int numberOfCores = cloudletDescriptor.getNumberOfCores();
            if(numberOfCores <= hostPeCnt) {
                splitted.add(cloudletDescriptor);
            } else {
                final long miPerCore = (cloudletDescriptor.getMi() / cloudletDescriptor.getNumberOfCores());
                while(numberOfCores > 0) {
                    final int fractionOfCores = hostPeCnt < numberOfCores ? hostPeCnt : numberOfCores;
                    final long totalMips = miPerCore * fractionOfCores;
                    final long totalMipsNotZero = totalMips == 0 ? 1 : totalMips;
                    CloudletDescriptor splittedDescriptor = new CloudletDescriptor(
                            splittedId,
                            cloudletDescriptor.getSubmissionDelay(),
                            totalMipsNotZero,
                            fractionOfCores,
                            cloudletDescriptor.getGroup());
                    splitted.add(splittedDescriptor);
                    splittedId++;
                    numberOfCores -= hostPeCnt;
                }
            }
        }

        logger.info("Splitted: " + jobs.size() + " into " + splitted.size());

        return splitted;
    }

    private List<CloudletDescriptor> loadJobsFromParams(Map<String, String> maybeParameters, double simulationSpeedUp) {
        List<CloudletDescriptor> retVal = new ArrayList<>();
        final String jobsAsJson = maybeParameters.get(SOURCE_OF_JOBS_PARAMS_JOBS);

        final List<CloudletDescriptor> deserialized = gson.fromJson(jobsAsJson, cloudletDescriptors);

        for (CloudletDescriptor cloudletDescriptor : deserialized) {
            retVal.add(speedUp(cloudletDescriptor, simulationSpeedUp));
        }

        logger.info("Deserialized " + retVal.size() + " jobs");

        return retVal;
    }

    private CloudletDescriptor speedUp(CloudletDescriptor cloudletDescriptor, double simulationSpeedUp) {
        final long cloudletDescriptorMi = cloudletDescriptor.getMi();
        final long nonNegativeMi = cloudletDescriptorMi < 1 ? 1 : cloudletDescriptorMi;
        final long speededUpMi = (long) (nonNegativeMi / simulationSpeedUp);
        final long newMi = speededUpMi == 0 ? 1 : speededUpMi;
        final long submissionDelayReal = cloudletDescriptor.getSubmissionDelay() < 0 ? 0L : cloudletDescriptor.getSubmissionDelay();
        final long submissionDelay = (long) (submissionDelayReal / simulationSpeedUp);
        final int numberOfCores = cloudletDescriptor.getNumberOfCores() < 0 ? 1 : cloudletDescriptor.getNumberOfCores();
        return new CloudletDescriptor(
                cloudletDescriptor.getJobId(),
                submissionDelay,
                newMi,
                numberOfCores,
                cloudletDescriptor.getGroup()
        );
    }

    private List<CloudletDescriptor> loadJobsFromDatabase(Map<String, String> maybeParameters) {
        throw new NotImplementedException("Feature not implemented yet!");
    }

    private List<CloudletDescriptor> loadJobsFromFile(Map<String, String> maybeParameters) {
        throw new NotImplementedException("Feature not implemented yet!");
    }

}
