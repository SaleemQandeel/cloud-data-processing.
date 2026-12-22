const express = require("express");

const router = express.Router();

const {
    createNewJob,
    getJobs,
    getJob,
    getJobResultsByJobId
} = require("../controllers/jobController");

router.get("/", getJobs);

router.post("/run", createNewJob);
router.get("/:id/results", getJobResultsByJobId);
router.get("/:id", getJob);

module.exports = router;