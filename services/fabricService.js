const axios = require("axios");
const fs = require("fs");
const {
    getAccessToken,
    getOneLakeAccessToken
} = require("../auth/msalConfig");
const fabricConfig = require("../config/fabricConfig");

async function runNotebook(parameters) {
    const token = await getAccessToken();

    const url =
        `${fabricConfig.baseUrl}/v1/workspaces/` +
        `${fabricConfig.workspaceId}/items/` +
        `${fabricConfig.notebookId}/jobs/instances?jobType=RunNotebook`;

    const payload = {
        executionData: {
            parameters: {
                run_id: {
                    value: parameters.run_id,
                    type: "string"
                },
                input_path: {
                    value: parameters.input_path,
                    type: "string"
                },
                file_format: {
                    value: parameters.file_format || "parquet",
                    type: "string"
                },
                output_dir: {
                    value: parameters.output_dir || "",
                    type: "string"
                },
                operations: {
                    value: parameters.operations || "all",
                    type: "string"
                },
                missing_strategy: {
                    value: parameters.missing_strategy || "drop",
                    type: "string"
                },
                drop_duplicates: {
                    value: String(
                        parameters.drop_duplicates === undefined ?
                        true :
                        parameters.drop_duplicates
                    ),
                    type: "string"
                },
                filter_expr: {
                    value: parameters.filter_expr || "",
                    type: "string"
                },
                months: {
                    value: parameters.months || "",
                    type: "string"
                },
                k_clusters: {
                    value: String(parameters.k_clusters || 4),
                    type: "string"
                },
                workers: {
                    value: String(parameters.workers || ""),
                    type: "string"
                }
            }
        }
    };

    const response = await axios.post(url, payload, {
        headers: {
            Authorization: `Bearer ${token}`,
            "Content-Type": "application/json"
        }
    });

    return {
        status: response.status,
        data: response.data,
        location: response.headers.location,
        retryAfter: response.headers["retry-after"]
    };
}

async function getJobStatus(jobInstanceId) {
    const token = await getAccessToken();

    const url =
        `${fabricConfig.baseUrl}/v1/workspaces/` +
        `${fabricConfig.workspaceId}/items/` +
        `${fabricConfig.notebookId}/jobs/instances/` +
        `${jobInstanceId}`;

    const response = await axios.get(url, {
        headers: {
            Authorization: `Bearer ${token}`
        }
    });

    return response.data;
}


async function waitForJobCompletion(jobInstanceId, onStatusChange) {
    const terminalStatuses = [
        "Completed",
        "Failed",
        "Cancelled",
        "Deduped"
    ];

    let consecutiveErrors = 0;

    while (true) {
        try {
            const result = await getJobStatus(jobInstanceId);

            consecutiveErrors = 0;

            if (onStatusChange) {
                await onStatusChange(result);
            }

            if (terminalStatuses.includes(result.status)) {
                return result;
            }

        } catch (error) {
            consecutiveErrors++;

            console.error(
                "Fabric status check failed:",
                error.message
            );

            if (consecutiveErrors >= 10) {
                throw error;
            }
        }

        await new Promise(resolve => setTimeout(resolve, 10000));
    }
}


async function getJobResults(runId) {
    const token = await getOneLakeAccessToken();

    const baseUrl =
        `https://onelake.dfs.fabric.microsoft.com/` +
        `${fabricConfig.workspaceId}/` +
        `${fabricConfig.lakehouseId}/` +
        `Files/outputs/${runId}/`;

    const headers = {
        Authorization: `Bearer ${token}`,
        "x-ms-version": "2021-06-08"
    };

    const response = await axios.get(
        baseUrl + "result.json", { headers: headers }
    );

    const results = response.data;

    const taskNames = [
        "data_prep",
        "overview",
        "time_aggregation",
        "top_zones",
        "feature_correlation",
        "linear_regression",
        "kmeans"
    ];

    results.tasks = {};

    for (const taskName of taskNames) {
        const taskUrl =
            baseUrl + "tasks/" + taskName + ".json";

        const taskResponse = await axios.get(
            taskUrl, { headers: headers }
        );

        results.tasks[taskName] = taskResponse.data;
    }

    return results;
}
async function uploadFileToOneLake(localFilePath, fileName) {
    const token = await getOneLakeAccessToken();

    const fileUrl =
        `https://onelake.dfs.fabric.microsoft.com/` +
        `${fabricConfig.workspaceId}/` +
        `${fabricConfig.lakehouseId}/` +
        `Files/inputs/${encodeURIComponent(fileName)}`;

    const headers = {
        Authorization: `Bearer ${token}`,
        "x-ms-version": "2021-06-08"
    };

    const fileStats = await fs.promises.stat(localFilePath);
    const fileSize = fileStats.size;

    // Create the file in OneLake
    await axios.put(fileUrl + "?resource=file", null, {
        headers: {
            ...headers,
            "Content-Length": 0
        }
    });

    const fileHandle = await fs.promises.open(localFilePath, "r");

    try {
        const chunkSize = 4 * 1024 * 1024;
        let position = 0;

        while (position < fileSize) {
            const buffer = Buffer.alloc(chunkSize);

            const result = await fileHandle.read(
                buffer,
                0,
                Math.min(chunkSize, fileSize - position),
                position
            );

            const chunk = buffer.slice(0, result.bytesRead);

            await axios.patch(
                fileUrl + `?action=append&position=${position}`,
                chunk, {
                    headers: {
                        ...headers,
                        "Content-Type": "application/octet-stream",
                        "Content-Length": chunk.length
                    }
                }
            );

            position += result.bytesRead;
        }

        // Finish uploading the file
        await axios.patch(
            fileUrl + `?action=flush&position=${fileSize}`,
            null, {
                headers: {
                    ...headers,
                    "Content-Length": 0
                }
            }
        );

    } finally {
        await fileHandle.close();
    }

    return {
        fileName: fileName,
        fileSize: fileSize,
        oneLakePath: `Files/inputs/${fileName}`
    };
}
module.exports = {
    runNotebook,
    getJobStatus,
    waitForJobCompletion,
    getJobResults,
    uploadFileToOneLake
};