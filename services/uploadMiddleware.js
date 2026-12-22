const multer = require("multer");
const path = require("path");
const fs = require("fs");

// Create uploads folder automatically if it does not exist
const uploadDirectory = path.join(__dirname, "..", "uploads");

fs.mkdirSync(uploadDirectory, { recursive: true });

const storage = multer.diskStorage({
    destination: function(req, file, callback) {
        callback(null, uploadDirectory);
    },

    filename: function(req, file, callback) {
        const uniqueName = Date.now() + "-" +
            Math.round(Math.random() * 1000000);

        callback(null, uniqueName + path.extname(file.originalname).toLowerCase());
    }
});

function fileFilter(req, file, callback) {
    const allowedExtensions = [".csv", ".json", ".parquet"];

    const extension = path.extname(file.originalname).toLowerCase();

    if (allowedExtensions.includes(extension)) {
        callback(null, true);
    } else {
        callback(new Error("Only CSV, JSON, and Parquet files are allowed"));
    }
}

const upload = multer({
    storage: storage,
    fileFilter: fileFilter,
    limits: {
        fileSize: 100 * 1024 * 1024
    }
});

module.exports = upload;