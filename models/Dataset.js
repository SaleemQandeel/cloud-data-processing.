const mongoose = require("mongoose");

const datasetSchema = new mongoose.Schema({
    id: {
        type: String,
        required: true,
        unique: true
    },
    originalName: {
        type: String,
        required: true
    },
    fileName: {
        type: String,
        required: true
    },
    fileSize: {
        type: Number,
        required: true
    },
    fileFormat: {
        type: String,
        required: true
    },
    oneLakePath: {
        type: String,
        required: true
    },
    input_path: {
        type: String,
        required: true
    },
    uploadedAt: {
        type: String,
        required: true
    }
});

const Dataset = mongoose.model("Dataset", datasetSchema);

module.exports = Dataset;