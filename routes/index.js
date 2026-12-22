const express = require("express");

const router = express.Router();

const jobRoutes = require("./jobRoutes");
const datasetRoutes = require("./datasetRoutes");

router.use("/jobs", jobRoutes);
router.use("/datasets", datasetRoutes);

module.exports = router;