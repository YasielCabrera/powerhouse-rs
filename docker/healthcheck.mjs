// The image has no curl. The path follows the settings of the server.
const { PH_SWITCHBOARD_PORT, BASE_PATH = "" } = process.env;
const url = `http://127.0.0.1:${PH_SWITCHBOARD_PORT}${BASE_PATH}/health`;
const response = await fetch(url, { signal: AbortSignal.timeout(4000) });
process.exit(response.ok ? 0 : 1);
