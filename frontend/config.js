const isLocalDevFrontend =
  window.location.hostname === "localhost" && window.location.port === "8080";

window.APP_CONFIG = {
  API_BASE_URL: isLocalDevFrontend ? "http://localhost:5000" : "",
  USE_MOCK_BY_DEFAULT: false
};
