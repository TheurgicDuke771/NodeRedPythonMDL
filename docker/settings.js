// Node-RED settings for the NodeRedPythonMDL stack (mounted read-only at /data/settings.js).
//
// The editor (flows, Function/Exec nodes, palette) is a scripting interface, so it is login-protected.
// Credentials come from the environment (docker/.env) and the container REFUSES TO START without them,
// so a missing variable can never leave the editor open.
//   NODE_RED_ADMIN_USER  editor user name
//   NODE_RED_ADMIN_HASH  bcrypt hash of the password (node-red admin hash-pw), single-quoted in .env
// The dashboard (/ui) is read-only charts and stays open on the LAN.

const adminUser = process.env.NODE_RED_ADMIN_USER;
const adminHash = process.env.NODE_RED_ADMIN_HASH;
if (!adminUser || !adminHash || !adminHash.startsWith("$2")) {
    throw new Error(
        "NODE_RED_ADMIN_USER and NODE_RED_ADMIN_HASH (a bcrypt hash) must be set in .env - refusing to start with an open editor"
    );
}

module.exports = {
    flowFile: "flows.json",
    flowFilePretty: true,
    uiPort: process.env.PORT || 1880,

    adminAuth: {
        type: "credentials",
        users: [{ username: adminUser, password: adminHash, permissions: "*" }],
        default: { permissions: "" },   // anonymous users get nothing
    },

    diagnostics: { enabled: true, ui: true },
    runtimeState: { enabled: false, ui: false },
    logging: { console: { level: "info", metrics: false, audit: false } },
    exportGlobalContextKeys: false,
    editorTheme: {
        projects: { enabled: false, workflow: { mode: "manual" } },
        codeEditor: { lib: "monaco", options: {} },
        markdownEditor: { mermaid: { enabled: true } },
        multiplayer: { enabled: false },
    },
    functionExternalModules: true,
    globalFunctionTimeout: 0,
    functionTimeout: 0,
    functionGlobalContext: {},
    debugMaxLength: 1000,
    mqttReconnectTime: 15000,
    serialReconnectTime: 15000,
};
