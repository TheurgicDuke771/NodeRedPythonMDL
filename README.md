NodeRedPythonMDL
================

Generate Table and Chart From MyDramaList API in Node-Red using Python 3.

## About

In this node red project I've used pythonshell node to process the data using python scripts. And node-red node ui-table node to display the data in tabular format. Lastly node-red dashboard *ui_chart* node to create a pie chart.  

The end result is 3 table containing top 15 South Korean, Chinese and Japanese dramas for current quater and a Pie chart of Top 100 dramas for the current quater. The dramas are sorted based on the **Ranking** from MyDramaList.com.   

A huge thanks to [this github repo](https://github.com/TheBoringDude/kuryana) for providing the scrapper API of MyDramaList.  

## Running with Docker

The stack in [`docker/`](./docker) runs Node-RED, Postgres 17 and Mosquitto.

```sh
cd docker
cp .env.example .env && chmod 600 .env   # fill in passwords and Emby credentials
docker compose up -d --build
```

- `flow.json` uses container paths (`/data/project/python_scripts/...`, venv `/opt/mdlenv`, logs in `/data/logs`, MQTT host `mqtt`). It no longer works with a bare-metal Node-RED install without changing those paths back.
- Database tables are created by `docker/initdb/` on first start with an empty `pgdata/`.
- To run compose from another directory (for example one that symlinks these files and keeps `data/`, `pgdata/` and `logs/` outside the repo), set `PROJECT_DIR` in that directory's `.env` to this repo's path.

## Screenshot
![Screenshot](./Screenshot.png)  
