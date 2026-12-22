const { ConfidentialClientApplication } = require("@azure/msal-node");

require("dotenv").config();

const msalConfig = {
    auth: {
        clientId: process.env.AZURE_CLIENT_ID,
        authority: `https://login.microsoftonline.com/${process.env.AZURE_TENANT_ID}`,
        clientSecret: process.env.AZURE_CLIENT_SECRET
    }
};

const cca = new ConfidentialClientApplication(msalConfig);

// Token for Microsoft Fabric REST API
async function getAccessToken() {
    const result = await cca.acquireTokenByClientCredential({
        scopes: ["https://api.fabric.microsoft.com/.default"]
    });

    return result.accessToken;
}

// Token for OneLake storage
async function getOneLakeAccessToken() {
    const result = await cca.acquireTokenByClientCredential({
        scopes: ["https://storage.azure.com/.default"]
    });

    return result.accessToken;
}

module.exports = {
    getAccessToken,
    getOneLakeAccessToken
};