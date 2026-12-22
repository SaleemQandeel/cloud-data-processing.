// Backend URL for Saleem's live Express/Node API (port 5000, CORS enabled for http://localhost:8080).
// Keep absolute URL while Frontend (8080) and Backend (5000) run on different ports.
window.APP_CONFIG = {
  API_BASE_URL: "http://localhost:5000",
  // false = talk to the real backend by default (required for the live demo).
  // The "Demo Mode (Mock JSON)" switch in the navbar can still enable
  // mock_result.json at any time for UI preview, even when this is false.
  USE_MOCK_BY_DEFAULT: false
};