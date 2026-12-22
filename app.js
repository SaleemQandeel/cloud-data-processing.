const express = require("express");
const cors = require("cors");
const routes = require("./routes");

const app = express();

app.use(cors({
    origin: "http://localhost:8080",
    methods: ["GET", "POST", "OPTIONS"],
    allowedHeaders: ["Content-Type"]
}));

app.use(express.json());

app.use("/api", routes);

module.exports = app;