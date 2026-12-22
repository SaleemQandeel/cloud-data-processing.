const { uploadFileToOneLake } = require("../services/fabricService");
const Dataset = require("../models/Dataset");

async function uploadDataset(req, res) {
    try {
        if (!req.file) {
            return res.status(400).json({
                success: false,
                message: "Please upload a dataset file"
            });
        }

        const file = req.file;

        const uploadResult = await uploadFileToOneLake(
            file.path,
            file.filename
        );

        const dataset = await Dataset.create({
            id: file.filename,
            originalName: file.originalname,
            fileName: file.filename,
            fileSize: file.size,
            fileFormat: file.originalname.split(".").pop().toLowerCase(),
            oneLakePath: uploadResult.oneLakePath,
            input_path: uploadResult.oneLakePath,
            uploadedAt: new Date().toISOString()
        });

        return res.status(201).json({
            success: true,
            message: "Dataset uploaded successfully to OneLake",
            dataset: dataset
        });

    } catch (error) {
        console.error("Dataset upload error:", error.response && error.response.data ?
            error.response.data : error.message);

        return res.status(500).json({
            success: false,
            message: "Failed to upload dataset to OneLake",
            error: error.response && error.response.data ?
                error.response.data : error.message
        });
    }
}

async function getDatasets(req, res) {
    try {
        const datasets = await Dataset.find().sort({ uploadedAt: -1 });

        return res.status(200).json({
            success: true,
            datasets: datasets
        });

    } catch (error) {
        return res.status(500).json({
            success: false,
            message: "Failed to retrieve datasets",
            error: error.message
        });
    }
}

async function registerExistingDataset(req, res) {
    try {
        const {
            fileName,
            originalName,
            fileSize
        } = req.body;

        if (!fileName || !originalName || !fileSize) {
            return res.status(400).json({
                success: false,
                message: "fileName, originalName and fileSize are required"
            });
        }

        const extension = originalName.split(".").pop().toLowerCase();

        if (!["csv", "json", "parquet"].includes(extension)) {
            return res.status(400).json({
                success: false,
                message: "Unsupported file format"
            });
        }

        const datasetData = {
            id: fileName,
            originalName: originalName,
            fileName: fileName,
            fileSize: Number(fileSize),
            fileFormat: extension,
            oneLakePath: "Files/inputs/" + fileName,
            input_path: "Files/inputs/" + fileName,
            uploadedAt: new Date().toISOString()
        };

        const dataset = await Dataset.findOneAndUpdate({ id: fileName }, { $set: datasetData }, {
            new: true,
            upsert: true,
            runValidators: true
        });

        return res.status(201).json({
            success: true,
            message: "Existing dataset registered successfully",
            dataset: dataset
        });

    } catch (error) {
        return res.status(500).json({
            success: false,
            message: "Failed to register existing dataset",
            error: error.message
        });
    }
}

module.exports = {
    uploadDataset,
    getDatasets,
    registerExistingDataset
};