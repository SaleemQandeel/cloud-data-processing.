const { randomUUID } = require("crypto");
const Job = require("../models/Job");
const Dataset = require("../models/Dataset");

const {
    runNotebook,
    waitForJobCompletion,
    getJobResults
} = require("../services/fabricService");

function formatError(error) {
    if (!error) {
        return null;
    }

    if (typeof error === "string") {
        return error;
    }

    try {
        return JSON.stringify(error);
    } catch (formattingError) {
        return String(error);
    }
}

function normalizeUtcIso(ts) {
    if (!ts) {
        return new Date().toISOString();
    }

    const s = String(ts).trim().replace(/(\.\d{3})\d+/, "$1");
    const hasZone = /([Zz]|[+-]\d{2}:?\d{2})$/.test(s);
    const parsed = Date.parse(hasZone ? s : `${s}Z`);

    return Number.isFinite(parsed) ? new Date(parsed).toISOString() : s;
}

async function monitorJobInBackground(jobId, fabricJobId) {
    try {
        const result = await waitForJobCompletion(
            fabricJobId,
            async function(status) {
                await Job.update(jobId, {
                    fabricStatus: status.status
                });
            }
        );

        await Job.update(jobId, {
            status: result.status,
            fabricStatus: result.status,
            completedAt: normalizeUtcIso(result.endTimeUtc),
            error: formatError(result.failureReason)
        });

    } catch (error) {
        await Job.update(jobId, {
            status: "Failed",
            error: formatError(
                error.response && error.response.data ?
                error.response.data : error.message
            ),
            completedAt: new Date().toISOString()
        });
    }
}

// Create and run a new job
async function createNewJob(req, res) {
    const {
        operation,
        datasetId,
        executors,
        missing_strategy,
        drop_duplicates,
        filter_expr,
        months,
        k_clusters,
        workers
    } = req.body;

    if (!operation || !datasetId) {
        return res.status(400).json({
            success: false,
            message: "Operation and datasetId are required"
        });
    }

    let jobId = null;

    try {
        const selectedDataset = await Dataset.findOne({
            id: datasetId
        });

        if (!selectedDataset) {
            return res.status(404).json({
                success: false,
                message: "Dataset not found"
            });
        }

        jobId = randomUUID();

        const job = {
            id: jobId,
            operation: operation,
            dataset: selectedDataset.originalName,
            datasetId: selectedDataset.id,
            executors: executors || 1,
            status: "Queued",
            fabricJobId: null,
            createdAt: new Date().toISOString(),
            startedAt: null,
            completedAt: null,
            error: null
        };

        await Job.create(job);

        await Job.update(jobId, {
            status: "Running",
            startedAt: new Date().toISOString()
        });

        const fabricResult = await runNotebook({
            run_id: jobId,
            input_path: selectedDataset.input_path,
            file_format: selectedDataset.fileFormat,
            operations: operation,
            missing_strategy: missing_strategy || "drop",
            drop_duplicates: drop_duplicates !== undefined &&
                drop_duplicates !== null ? drop_duplicates : true,
            filter_expr: filter_expr || "",
            months: months || "",
            k_clusters: k_clusters || 4,
            workers: workers || ""
        });

        const fabricJobId = fabricResult.location ?
            fabricResult.location.split("/").pop() : null;

        if (!fabricJobId) {
            throw new Error("Fabric did not return a job ID");
        }

        await Job.update(jobId, {
            status: "Submitted",
            fabricJobId: fabricJobId,
            fabricStatusUrl: fabricResult.location
        });

        monitorJobInBackground(jobId, fabricJobId);

        const savedJob = await Job.findById(jobId);

        return res.status(202).json({
            success: true,
            message: "Job submitted to Microsoft Fabric",
            job: savedJob
        });

    } catch (error) {
        console.error("Job submission error:", error.message);

        const errorMessage = formatError(
            error.response && error.response.data ?
            error.response.data : error.message
        );

        if (jobId) {
            try {
                await Job.update(jobId, {
                    status: "Failed",
                    error: errorMessage,
                    completedAt: new Date().toISOString()
                });
            } catch (updateError) {
                console.error(
                    "Failed to update job status:",
                    updateError.message
                );
            }
        }

        return res.status(500).json({
            success: false,
            message: "Failed to submit job to Microsoft Fabric",
            error: errorMessage
        });
    }
}

// Get all jobs
async function getJobs(req, res) {
    try {
        const jobs = await Job.findAll();

        return res.json({
            success: true,
            jobs: jobs
        });

    } catch (error) {
        return res.status(500).json({
            success: false,
            message: "Failed to retrieve jobs",
            error: error.message
        });
    }
}

// Get one job
async function getJob(req, res) {
    try {
        const job = await Job.findById(req.params.id);

        if (!job) {
            return res.status(404).json({
                success: false,
                message: "Job not found"
            });
        }

        return res.json({
            success: true,
            job: job
        });

    } catch (error) {
        return res.status(500).json({
            success: false,
            message: "Failed to retrieve job",
            error: error.message
        });
    }
}

// Get job results
async function getJobResultsByJobId(req, res) {
    try {
        const job = await Job.findById(req.params.id);

        if (!job) {
            return res.status(404).json({
                success: false,
                message: "Job not found"
            });
        }

        if (job.status !== "Completed") {
            return res.status(400).json({
                success: false,
                message: "Job is not completed yet",
                status: job.status
            });
        }

        const results = await getJobResults(job.id);

        return res.status(200).json({
            success: true,
            jobId: job.id,
            results: results
        });

    } catch (error) {
        console.error("Error retrieving job results:", error.message);

        return res.status(500).json({
            success: false,
            message: "Failed to retrieve job results",
            error: formatError(
                error.response && error.response.data ?
                error.response.data : error.message
            ),
        });
    }
}

module.exports = {
    createNewJob,
    getJobs,
    getJob,
    getJobResultsByJobId
};