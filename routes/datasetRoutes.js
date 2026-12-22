const express = require("express");
const router = express.Router();

const upload = require("../services/uploadMiddleware");
const {
    uploadDataset,
    getDatasets,
    registerExistingDataset
} = require("../controllers/datasetController");

router.post("/upload", upload.single("dataset"), uploadDataset);
router.post("/register", registerExistingDataset);
router.get("/", getDatasets);
module.exports = router;