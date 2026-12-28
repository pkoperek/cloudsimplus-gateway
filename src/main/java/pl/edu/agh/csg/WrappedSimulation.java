package pl.edu.agh.csg;

import com.google.gson.Gson;
import org.apache.commons.math3.stat.StatUtils;
import org.cloudbus.cloudsim.cloudlets.Cloudlet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import static org.apache.commons.math3.stat.StatUtils.percentile;

public class WrappedSimulation {

    private static final Logger logger = LoggerFactory.getLogger(WrappedSimulation.class.getName());
    private static final int HISTORY_LENGTH = 30 * 60; // 30 minutes * 60s
    private final double queueWaitPenalty;
    private final List<CloudletDescriptor> initialJobsDescriptors;
    private final double simulationSpeedUp;
    private final List<String> metricsNames = Arrays.asList(
            "vmAllocatedRatioHistory",
            "avgCPUUtilizationHistory",
            "p90CPUUtilizationHistory",
            "avgMemoryUtilizationHistory",
            "p90MemoryUtilizationHistory",
            "waitingJobsRatioGlobalHistory",
            "waitingJobsRatioRecentHistory"
    );

    private final MetricsStorage metricsStorage = new MetricsStorage(HISTORY_LENGTH, metricsNames);
    private final Gson gson = new Gson();
    private final double INTERVAL = 1.0;
    private final String identifier;
    private final Map<String, Integer> initialVmsCount;
    private final SimulationSettings settings;
    private final SimulationHistory simulationHistory;
    private final boolean aggregatedActions;
    private final long actionCooldownSteps;
    private long currentStep = 0;
    private long nextActionAllowedAtStep = 0;
    private CloudSimProxy cloudSimProxy;
    private VmCounter vmCounter;

    public WrappedSimulation(SimulationSettings simulationSettings,
                             String identifier,
                             Map<String, Integer> initialVmsCount,
                             double simulationSpeedUp,
                             double queueWaitPenalty,
                             List<CloudletDescriptor> jobs,
                             boolean aggregatedActions,
                             double actionCooldownSeconds) {
        if (!(actionCooldownSeconds >= 0)) {
            throw new IllegalArgumentException("Action cooldown can't be negative: " + actionCooldownSeconds);
        }

        this.settings = simulationSettings;
        this.identifier = identifier;
        this.initialVmsCount = initialVmsCount;
        this.initialJobsDescriptors = jobs;
        this.simulationSpeedUp = simulationSpeedUp;
        this.queueWaitPenalty = queueWaitPenalty;
        this.simulationHistory = new SimulationHistory();
        this.aggregatedActions = aggregatedActions;
        // counted in steps, as comparing the simulation clock is prone to rounding errors
        this.actionCooldownSteps = (long) Math.ceil(actionCooldownSeconds / simulationSpeedUp / INTERVAL);

        info("Creating simulation: " + identifier);
    }

    private void info(String message) {
        logger.info(getIdentifier() + " " + message);
    }

    private void debug(String message) {
        logger.debug(getIdentifier() + " " + message);
    }

    public String getIdentifier() {
        return identifier;
    }

    public ResetResult reset() {
        info("Reset initiated");

        // first attempt to store some memory
        metricsStorage.clear();
        this.currentStep = 0;
        this.nextActionAllowedAtStep = 0;
        this.vmCounter = new VmCounter(this.settings.getMaxVmsPerSize());
        this.vmCounter.initializeCapacity(CloudSimProxy.SMALL, initialVmsCount.get(CloudSimProxy.SMALL));
        this.vmCounter.initializeCapacity(CloudSimProxy.MEDIUM, initialVmsCount.get(CloudSimProxy.MEDIUM));
        this.vmCounter.initializeCapacity(CloudSimProxy.LARGE, initialVmsCount.get(CloudSimProxy.LARGE));

        // TreeMap: groups are processed in the order of their numbers
        final Map<Integer, List<Cloudlet>> cloudletsByGroup = initialJobsDescriptors
                .stream()
                .collect(Collectors.groupingBy(
                        CloudletDescriptor::getGroup,
                        TreeMap::new,
                        Collectors.mapping(CloudletDescriptor::toCloudlet, Collectors.toList())));
        cloudSimProxy = new CloudSimProxy(
                settings, initialVmsCount, new ArrayList<>(cloudletsByGroup.values()), simulationSpeedUp);

        double[] obs = getObservation();
        return new ResetResult(obs);
    }

    public void close() {
        info("Simulation is synchronous - doing nothing");
    }

    public String render() {
        double[][] renderedEnv = {
                metricsStorage.metricValuesAsPrimitives("vmAllocatedRatioHistory"),
                metricsStorage.metricValuesAsPrimitives("avgCPUUtilizationHistory"),
                metricsStorage.metricValuesAsPrimitives("p90CPUUtilizationHistory"),
                metricsStorage.metricValuesAsPrimitives("avgMemoryUtilizationHistory"),
                metricsStorage.metricValuesAsPrimitives("p90MemoryUtilizationHistory"),
                metricsStorage.metricValuesAsPrimitives("waitingJobsRatioGlobalHistory"),
                metricsStorage.metricValuesAsPrimitives("waitingJobsRatioRecentHistory")
        };

        return gson.toJson(renderedEnv);
    }

    public SimulationStepResult step(int action) {
        if (cloudSimProxy == null) {
            throw new RuntimeException("Simulation not reset! Please call the reset() function!");
        }

        debug("Executing action: " + action);

        long startAction = System.nanoTime();
        executeAction(action);
        long stopAction = System.nanoTime();
        currentStep++;
        cloudSimProxy.runFor(INTERVAL);

        long startMetrics = System.nanoTime();
        collectMetrics();
        long stopMetrics = System.nanoTime();

        boolean done = !cloudSimProxy.isRunning();
        double[] observation = getObservation();
        double reward = calculateReward();

        this.simulationHistory.record("action", action);
        this.simulationHistory.record("reward", reward);
        this.simulationHistory.record("resourceCost", cloudSimProxy.getRunningCost());
        this.simulationHistory.record("small_vms", this.vmCounter.getStartedVms(CloudSimProxy.SMALL));
        this.simulationHistory.record("medium_vms", this.vmCounter.getStartedVms(CloudSimProxy.MEDIUM));
        this.simulationHistory.record("large_vms", this.vmCounter.getStartedVms(CloudSimProxy.LARGE));

        if(!cloudSimProxy.isRunning()) {
            this.simulationHistory.logHistory();
            this.simulationHistory.reset();
        }

        double metricsTime = (stopMetrics - startMetrics) / 1_000_000_000d;
        double actionTime = (stopAction - startAction) / 1_000_000_000d;
        debug("Step finished (action: " + action + ") is done: " + done +
                " Length of future events queue: " + cloudSimProxy.getNumberOfFutureEvents() +
                " Metrics (s): " + metricsTime +
                " Action (s): " + actionTime);

        return new SimulationStepResult(
                done,
                observation,
                reward,
                cloudSimProxy.getState()
        );
    }

    private void executeAction(int action) {
        if (currentStep < nextActionAllowedAtStep) {
            debug("Action " + action + " ignored: cooldown is active for the next "
                    + (nextActionAllowedAtStep - currentStep) + " step(s)");
            return;
        }

        final long vmsBefore = vmCounter.getAllStartedVmsCount();
        if(aggregatedActions) {
            executeAggregatedAction(action);
        } else {
            executeFineGrainedAction(action);
        }

        // only actions which actually changed the infrastructure start the cooldown
        // (a single action never both adds and removes VMs, so comparing the totals is enough)
        if (vmCounter.getAllStartedVmsCount() != vmsBefore) {
            nextActionAllowedAtStep = currentStep + actionCooldownSteps;
        }
    }

    private void executeAggregatedAction(int action) {
        switch (action) {
            case 0:
                // nothing happens
                break;
            case 1:
                // adding a new vm of every type
                addNewVM(CloudSimProxy.SMALL);
                addNewVM(CloudSimProxy.MEDIUM);
                addNewVM(CloudSimProxy.LARGE);
                break;
            case 2:
                // removing randomly one of the vms
                removeVM(CloudSimProxy.SMALL);
                removeVM(CloudSimProxy.MEDIUM);
                removeVM(CloudSimProxy.LARGE);
                break;
        }
    }

    private void executeFineGrainedAction(int action) {
        switch (action) {
            case 0:
                // nothing happens
                break;
            case 1:
                // adding a new vm
                addNewVM(CloudSimProxy.SMALL);
                break;
            case 2:
                // removing randomly one of the vms
                removeVM(CloudSimProxy.SMALL);
                break;
            case 3:
                addNewVM(CloudSimProxy.MEDIUM);
                break;
            case 4:
                removeVM(CloudSimProxy.MEDIUM);
                break;
            case 5:
                addNewVM(CloudSimProxy.LARGE);
                break;
            case 6:
                removeVM(CloudSimProxy.LARGE);
                break;
        }
    }

    private void removeVM(String type) {
        if (cloudSimProxy.removeRandomlyVM(type)) {
            this.vmCounter.recordRemovedVM(type);
        } else {
            debug("Removing a VM of type "
                    + type + " requested but the request was ignored. Stats: "
                    + " S: " + this.vmCounter.getStartedVms(CloudSimProxy.SMALL)
                    + " M: " + this.vmCounter.getStartedVms(CloudSimProxy.MEDIUM)
                    + " L: " + this.vmCounter.getStartedVms(CloudSimProxy.LARGE)
            );
        }
    }

    private void addNewVM(String type) {
        if (vmCounter.hasCapacity(type)) {
            cloudSimProxy.addNewVM(type);
            vmCounter.recordNewVM(type);
        } else {
            debug("Adding a VM of type "
                    + type
                    + " requested but the request was ignored (MAX_VMS_PER_SIZE "
                    + this.settings.getMaxVmsPerSize() + " reached) Stats: "
                    + " S: " + this.vmCounter.getStartedVms(CloudSimProxy.SMALL)
                    + " M: " + this.vmCounter.getStartedVms(CloudSimProxy.MEDIUM)
                    + " L: " + this.vmCounter.getStartedVms(CloudSimProxy.LARGE)
            );
        }
    }

    private double percentileWithDefault(double[] values, double percentile, double defaultValue) {
        if (values.length == 0) {
            return defaultValue;
        }

        return percentile(values, percentile);
    }

    private void collectMetrics() {
        double[] cpuPercentUsage = cloudSimProxy.getVmCpuUsage();
        Arrays.sort(cpuPercentUsage);

        double[] memPercentageUsage = cloudSimProxy.getVmMemoryUsage();
        Arrays.sort(memPercentageUsage);

        double waitingJobsRatioGlobal = getWaitingJobsRatioGlobal();
        double waitingJobsRatioRecent = getWaitingJobsRatioRecent();

        metricsStorage.updateMetric("vmAllocatedRatioHistory", getVmAllocatedRatio());
        metricsStorage.updateMetric("avgCPUUtilizationHistory", safeMean(cpuPercentUsage));
        metricsStorage.updateMetric("p90CPUUtilizationHistory", percentileWithDefault(cpuPercentUsage, 0.90, 0));
        metricsStorage.updateMetric("avgMemoryUtilizationHistory", safeMean(memPercentageUsage));
        metricsStorage.updateMetric("p90MemoryUtilizationHistory", percentileWithDefault(memPercentageUsage, 0.90, 0));
        metricsStorage.updateMetric("waitingJobsRatioGlobalHistory", waitingJobsRatioGlobal);
        metricsStorage.updateMetric("waitingJobsRatioRecentHistory", waitingJobsRatioRecent);
    }

    private double getWaitingJobsRatioRecent() {
        final int submittedJobsCountLastInterval = cloudSimProxy.getSubmittedJobsCountLastInterval();
        if (submittedJobsCountLastInterval == 0) {
            return 0.0;
        }
        return cloudSimProxy.getWaitingJobsCountInterval(INTERVAL) / (double) submittedJobsCountLastInterval;
    }

    private double getWaitingJobsRatioGlobal() {
        final int submittedJobsCount = cloudSimProxy.getSubmittedJobsCount();
        if (submittedJobsCount == 0) {
            return 0.0;
        }

        return cloudSimProxy.getWaitingJobsCount() / (double) submittedJobsCount;
    }

    private double getVmAllocatedRatio() {
        return ((double) cloudSimProxy.getNumberOfActiveCores()) / settings.getAvailableCores();
    }


    private double[] getObservation() {
        return new double[]{
                metricsStorage.getLastMetricValue("vmAllocatedRatioHistory"),
                metricsStorage.getLastMetricValue("avgCPUUtilizationHistory"),
                metricsStorage.getLastMetricValue("p90CPUUtilizationHistory"),
                metricsStorage.getLastMetricValue("avgMemoryUtilizationHistory"),
                metricsStorage.getLastMetricValue("p90MemoryUtilizationHistory"),
                metricsStorage.getLastMetricValue("waitingJobsRatioGlobalHistory"),
                metricsStorage.getLastMetricValue("waitingJobsRatioRecentHistory")
        };
    }

    private double safeMean(double[] values) {
        if (values.length == 0) {
            return 0.0;
        }

        if (values.length == 1) {
            return values[0];
        }

        return StatUtils.mean(values);
    }

    private double calculateReward() {
        // reward is the negative cost of running the infrastructure
        // - any penalties from jobs waiting in the queue
        final double vmRunningCost = cloudSimProxy.getRunningCost();
        final double penalty = this.cloudSimProxy.getWaitingJobsCount() * this.queueWaitPenalty * simulationSpeedUp;
        return -vmRunningCost - penalty;
    }

    public void seed() {
        // there is no randomness so far...
    }

    public double clock() {
        return cloudSimProxy.clock();
    }

    public CloudSimProxy getSimulation() {
        return cloudSimProxy;
    }
}
