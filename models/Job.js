const mongoose = require("mongoose");

const jobSchema = new mongoose.Schema({
    id: {
        type: String,
        required: true,
        unique: true
    },
    operation: {
        type: String,
        required: true
    },
    dataset: String,
    datasetId: String,
    executors: Number,
    status: String,
    fabricJobId: String,
    createdAt: String,
    startedAt: String,
    completedAt: {
        type: String,
        default: null
    },
    error: {
        type: String,
        default: null
    },
    fabricStatusUrl: String,
    fabricStatus: String
});

const JobModel = mongoose.model("Job", jobSchema);

class Job {
    static async create(jobData) {
        return await JobModel.create(jobData);
    }

    static async findAll() {
        return await JobModel.find().sort({ createdAt: -1 });
    }

    static async findById(id) {
        return await JobModel.findOne({ id: id });
    }

    static async update(id, updates) {
        return await JobModel.findOneAndUpdate({ id: id }, { $set: updates }, { new: true });
    }
}

module.exports = Job;