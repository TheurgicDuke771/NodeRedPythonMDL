# Node-RED (Debian) + Python venv for NodeRedPythonMDL
# Pinned to the version the stack was built with; bump deliberately.
FROM nodered/node-red:5.0.12-debian

USER root
RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends python3-venv \
    && apt-get clean

# Python venv with the project's requirements (pythonshell nodes point at /opt/mdlenv)
COPY --from=project requirements.txt /tmp/requirements.txt
RUN python3 -m venv /opt/mdlenv \
    && /opt/mdlenv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
    && chown -R node-red:root /opt/mdlenv
# Fail the build, not the 06:00 cron, if a dependency is missing or does not load on this platform.
RUN /opt/mdlenv/bin/python -c "import curl_cffi, pandas, psycopg2, dotenv, pytz, requests; print('python deps ok')"

USER node-red
# Palette nodes used by flow.json
RUN npm install --no-fund --no-update-notifier --omit=dev \
    node-red-contrib-pythonshell \
    node-red-dashboard \
    node-red-node-ui-table \
    node-red-contrib-cron-plus
