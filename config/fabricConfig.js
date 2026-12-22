module.exports = {
    baseUrl: process.env.FABRIC_BASE_URL,
    workspaceId: process.env.FABRIC_WORKSPACE_ID,
    notebookId: process.env.FABRIC_NOTEBOOK_ID,
    lakehouseId: process.env.FABRIC_LAKEHOUSE_ID,
    defaultN: Number(process.env.FABRIC_DEFAULT_N || 1)
};