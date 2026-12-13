# Rideau Canal Skateway: Real-time Monitoring System

A real-time data streaming and visualization system for the Rideau Canal Skateway in Ottawa. Simulated
IoT sensors at three locations report ice and weather conditions every 10 seconds. Azure Stream
Analytics turns the readings into 5-minute safety summaries, which are stored in Azure Cosmos DB for a
live dashboard and archived in Azure Blob Storage.

**Live dashboard:** https://rideau-dashboard-069ig.azurewebsites.net
**Video demonstration:** https://youtu.be/l5lTRVGBtRQ

---

## Contents

1. [Student information](#1-student-information)
2. [Scenario overview](#2-scenario-overview)
3. [System architecture](#3-system-architecture)
4. [Implementation overview](#4-implementation-overview)
5. [Repository links](#5-repository-links)
6. [Video demonstration](#6-video-demonstration)
7. [Setup instructions](#7-setup-instructions)
8. [Results and analysis](#8-results-and-analysis)
9. [Challenges and solutions](#9-challenges-and-solutions)
10. [AI tools disclosure](#10-ai-tools-disclosure)
11. [References](#11-references)

---

## 1. Student information

| | |
| --- | --- |
| **Name** | Abdullah Al-Hajjar |
| **Student ID** | 040656012 |
| **Course** | CST8916 - Remote Data and Real-time Applications, Fall 2026 |
| **Main repository** (this one) | https://github.com/AbdullahAl-Hajjar/rideau-canal-monitoring |
| **Sensor simulation** | https://github.com/AbdullahAl-Hajjar/rideau-canal-sensor-simulation |
| **Web dashboard** | https://github.com/AbdullahAl-Hajjar/rideau-canal-dashboard |

All links, including the video, are also in [`LINKS.md`](LINKS.md).

## 2. Scenario overview

### Problem statement

The Rideau Canal Skateway is a 7.8 km skating rink on a working canal. Whether it can open, and
which sections are safe, depends on ice thickness and on how cold the ice surface is. Both change
through the day with the weather, and both vary along the canal. Manual measurements are slow and
infrequent, so a section can become unsafe between checks. The National Capital Commission (NCC) needs
continuous, location-by-location monitoring, with a clear status that staff (and the public) can read
at a glance.

### System objectives

1. **Collect** ice thickness, surface temperature, snow accumulation and air temperature every 10
   seconds from three locations: Dow's Lake, Fifth Avenue and the NAC.
2. **Process in real time:** summarize each location's readings every 5 minutes and classify it as
   **Safe**, **Caution** or **Unsafe** using the NCC rules.
3. **Store** the summaries in a fast database for the dashboard (Cosmos DB), and **archive** them for
   historical analysis (Blob Storage).
4. **Display** live conditions on a public web dashboard that refreshes itself and shows the
   last hour's trends.

## 3. System architecture

![Architecture diagram](architecture/architecture-diagram.png)

The diagram source is [`architecture/architecture-diagram.svg`](architecture/architecture-diagram.svg).

### Data flow

1. **Sensors → IoT Hub.** The Python simulator runs three IoT Hub devices. Each sends a JSON reading
   every 10 s over MQTT/TLS, authenticated with its own device key.
2. **IoT Hub → Stream Analytics.** The job reads the hub's built-in event endpoint. It uses each
   reading's own `timestamp` as event time (`TIMESTAMP BY`), so readings are grouped by when they were
   measured, not when they arrived.
3. **Stream Analytics → Cosmos DB (hot path).** Every 5 minutes (tumbling window), the job writes one
   document per location: averages, min/max, max snow, reading count and `safetyStatus`. The document
   ID is `{location}-{timestamp}`, so a re-run upserts instead of duplicating.
4. **Stream Analytics → Blob Storage (cold path).** The same summaries are appended as line-separated
   JSON to `historical-data/aggregations/{date}/{time}`, one folder per hour.
5. **Cosmos DB → App Service → browser.** The Express API on App Service queries Cosmos DB through
   its managed identity. The dashboard page calls the API every 30 seconds.

### Azure services used

| Service | Resource | Configuration | Role |
| --- | --- | --- | --- |
| Azure IoT Hub | `rideau-hub-069ig` | F1 (free), North Central US, 2 partitions | Secure device ingestion (per-device identity and keys) |
| Azure Stream Analytics | `rideau-asa-069ig` | Standard V2, 1/3 streaming unit, compatibility level 1.2 | 5-minute tumbling-window aggregation and safety classification |
| Azure Cosmos DB for NoSQL | `rideau-cosmos-069igbe` | Serverless, Belgium Central | Low-latency store for the dashboard (`RideauCanalDB` / `SensorAggregations`, partition key `/location`) |
| Azure Blob Storage | `rideaust069ig` | StorageV2, LRS, no public access, TLS 1.2 | Historical archive (`historical-data`) |
| Azure App Service | `rideau-dashboard-069ig` | Linux F1 (free), Node 24 LTS, HTTPS only | Hosts the dashboard and its API |

## 4. Implementation overview

### IoT sensor simulation
Repository: [rideau-canal-sensor-simulation](https://github.com/AbdullahAl-Hajjar/rideau-canal-sensor-simulation)

* `sensor_simulator.py` runs three async `IoTHubDeviceClient`s (Azure IoT Device SDK for Python)
  concurrently.
* Each sensor sends `deviceId`, `location`, `timestamp` (UTC ISO 8601), `iceThickness`,
  `surfaceTemperature`, `snowAccumulation` and `externalTemperature` every 10 seconds.
* Values follow a mean-reverting random walk around a per-location baseline
  ([`config/sensor_config.json`](https://github.com/AbdullahAl-Hajjar/rideau-canal-sensor-simulation/blob/main/config/sensor_config.json)),
  so they change smoothly and stay realistic.
* Dow's Lake is set up to be usually Safe, Fifth Avenue usually Caution, and the NAC right on the
  Caution/Unsafe line. That way the demo shows all three states and real transitions between them.

### Azure IoT Hub configuration
* Free F1 tier: 8,000 messages/day. Three sensors at one message every 10 s use 25,920/day, so the
  simulator runs for tests and demos rather than 24/7.
* Three device identities: `sensor-dows-lake`, `sensor-fifth-avenue`, `sensor-nac`. Each uses
  symmetric-key authentication, and its connection string lives only in the simulator's local `.env`.
* New hubs have SAS-key authentication disabled by default (`disableLocalAuth`). I enabled it, because
  device keys and the Stream Analytics IoT Hub input both use it (see challenge 2).
* Stream Analytics reads through the `service` shared access policy on the `$Default` consumer group.

### Stream Analytics job
Full query: [`stream-analytics/query.sql`](stream-analytics/query.sql)

```sql
WITH WindowAggregates AS (
    SELECT location,
           DATEADD(minute, -5, System.Timestamp()) AS windowStart,
           System.Timestamp() AS windowEnd,
           ROUND(AVG(iceThickness), 2) AS avgIceThickness,
           ROUND(MIN(iceThickness), 2) AS minIceThickness,
           ROUND(MAX(iceThickness), 2) AS maxIceThickness,
           ROUND(AVG(surfaceTemperature), 2) AS avgSurfaceTemperature,
           ROUND(MIN(surfaceTemperature), 2) AS minSurfaceTemperature,
           ROUND(MAX(surfaceTemperature), 2) AS maxSurfaceTemperature,
           ROUND(MAX(snowAccumulation), 2) AS maxSnowAccumulation,
           ROUND(AVG(externalTemperature), 2) AS avgExternalTemperature,
           COUNT(*) AS readingCount
    FROM [iothub-input] TIMESTAMP BY [timestamp]
    GROUP BY location, TumblingWindow(minute, 5)
),
WithStatus AS (
    SELECT CONCAT(location, '-', CAST(windowEnd AS nvarchar(max))) AS id, *,
           CASE WHEN avgIceThickness >= 30 AND avgSurfaceTemperature <= -2 THEN 'Safe'
                WHEN avgIceThickness >= 25 AND avgSurfaceTemperature <= 0  THEN 'Caution'
                ELSE 'Unsafe' END AS safetyStatus
    FROM WindowAggregates
)
SELECT * INTO [cosmos-output] FROM WithStatus
SELECT * INTO [blob-output]   FROM WithStatus
```

* **Window:** `TumblingWindow(minute, 5)` grouped by `location`. Windows are fixed, non-overlapping
  5-minute intervals, so each reading counts exactly once.
* **Event time:** `TIMESTAMP BY [timestamp]`, with out-of-order tolerance 5 s, late arrival 10 s and
  policy *Adjust*.
* **Safety status:** applied to the window averages, in rule order, so Safe is checked before Caution.
* **One CTE, two outputs:** Cosmos DB and Blob Storage receive identical rows.
* **Authentication:** the job's system-assigned managed identity writes to both outputs, using the
  *Cosmos DB Built-in Data Contributor* role on Cosmos DB and *Storage Blob Data Contributor* on the
  storage account. No storage or database keys are stored in the job.

### Cosmos DB setup
* Database `RideauCanalDB`, container `SensorAggregations`, partition key `/location`.
* Document ID `{location}-{timestamp}`, e.g. `NAC-2026-12-13T03:15:00.0000000Z`.
* Partitioning by location fits the dashboard's queries. The two most frequent ones ("latest window
  for a location" and "last hour for a location") each stay inside one partition, which costs about
  3 RU.
* **Serverless** capacity: no fixed throughput to pay for. At 3 documents every 5 minutes, the workload
  costs fractions of a cent per day.

Example document (Cosmos DB system fields omitted):

```json
{
  "id": "NAC-2026-12-13T03:15:00.0000000Z",
  "location": "NAC",
  "windowStart": "2026-12-13T03:10:00.0000000Z",
  "windowEnd": "2026-12-13T03:15:00.0000000Z",
  "avgIceThickness": 25.46,
  "minIceThickness": 25.07,
  "maxIceThickness": 25.83,
  "avgSurfaceTemperature": -0.21,
  "minSurfaceTemperature": -0.96,
  "maxSurfaceTemperature": 0.69,
  "maxSnowAccumulation": 2.46,
  "avgExternalTemperature": -3.33,
  "readingCount": 30,
  "safetyStatus": "Caution"
}
```

### Blob Storage configuration
* Container `historical-data` (private, no anonymous access).
* Path pattern `aggregations/{date}/{time}`, with date format `yyyy/MM/dd` and time format `HH`. For
  example, `aggregations/2026/12/13/03/0_<guid>_1.json` holds all windows for 03:00–03:59 UTC.
* Format: **line-separated JSON**, one window per line. It can be read with any JSON-lines tool, or
  queried later with Synapse/Fabric, without loading a whole array.

### Web dashboard
Repository: [rideau-canal-dashboard](https://github.com/AbdullahAl-Hajjar/rideau-canal-dashboard)

* **Backend:** Node.js and Express 5 with `@azure/cosmos`. The API endpoints are:
  * `/api/latest`: the latest window for each location
  * `/api/history`: windows for the last N minutes
  * `/api/status`: the overall status, where the worst location wins, plus any stale sensors
  * `/api/health`: a health check
* **Frontend:** HTML, CSS and JavaScript with Chart.js:
  * 3 location cards with Safe/Caution/Unsafe badges
  * overall system status in the header
  * 30-second auto-refresh with a countdown
  * two last-hour trend charts (ice thickness, surface temperature) with the safety thresholds drawn
    as dashed lines
* 5 API tests (`npm test`) run against an in-memory fake of Cosmos DB.

### Azure App Service deployment
* Linux **F1 (free)** plan, Node 24 LTS, startup command `npm start`.
* Zip deployment, with `SCM_DO_BUILD_DURING_DEPLOYMENT=true` so App Service runs `npm install`.
* The **system-assigned managed identity** has the read-only *Cosmos DB Built-in Data Reader* role, so
  no database key exists in the app or its settings.
* HTTPS only, TLS 1.2 minimum, FTP disabled.
* Step-by-step commands are in the [dashboard README](https://github.com/AbdullahAl-Hajjar/rideau-canal-dashboard#7-deployment-to-azure-app-service).

## 5. Repository links

| | Link |
| --- | --- |
| Sensor simulation | https://github.com/AbdullahAl-Hajjar/rideau-canal-sensor-simulation |
| Web dashboard | https://github.com/AbdullahAl-Hajjar/rideau-canal-dashboard |
| **Live dashboard** | https://rideau-dashboard-069ig.azurewebsites.net |

## 6. Video demonstration

https://youtu.be/l5lTRVGBtRQ

## 7. Setup instructions

### Prerequisites
* An Azure subscription, and the Azure CLI with the `azure-iot` and `stream-analytics` extensions
* Python 3.10+ (simulator) and Node.js 20+ (dashboard)
* Git

### High-level setup

```bash
RG=cst8916-final-rg; LOC=northcentralus
az group create -n $RG -l $LOC

# 1. IoT Hub and three devices
az iot hub create -g $RG -n rideau-hub-069ig -l $LOC --sku F1 --partition-count 2
az iot hub update -n rideau-hub-069ig --set properties.disableLocalAuth=false
for d in dows-lake fifth-avenue nac; do az iot hub device-identity create -n rideau-hub-069ig -d sensor-$d; done

# 2. Storage account and archive container
az storage account create -g $RG -n rideaust069ig -l $LOC --sku Standard_LRS --allow-blob-public-access false
az storage container create --account-name rideaust069ig -n historical-data --auth-mode login

# 3. Cosmos DB (serverless): database, and container partitioned by location
az cosmosdb create -g $RG -n rideau-cosmos-069igbe --locations regionName=belgiumcentral --capabilities EnableServerless
az cosmosdb sql database create -g $RG -a rideau-cosmos-069igbe -n RideauCanalDB
az cosmosdb sql container create -g $RG -a rideau-cosmos-069igbe -d RideauCanalDB -n SensorAggregations --partition-key-path /location
```

4. **Stream Analytics job** (portal: *Create a resource → Stream Analytics job*, Standard V2, 1/3 SU,
   system-assigned identity):
   * **Input** `iothub-input`: IoT Hub, policy `service`, consumer group `$Default`, JSON/UTF-8.
   * **Output** `cosmos-output`: Cosmos DB `RideauCanalDB`/`SensorAggregations`, document ID `id`,
     authentication *Managed Identity*. Give the job's identity the *Cosmos DB Built-in Data Contributor*
     role.
   * **Output** `blob-output`: container `historical-data`, path `aggregations/{date}/{time}`, date
     `yyyy/MM/dd`, time `HH`, JSON *line separated*, authentication *Managed Identity*. Give the job's
     identity *Storage Blob Data Contributor*.
   * **Query:** paste [`stream-analytics/query.sql`](stream-analytics/query.sql), then **Start** the job.
5. **Simulator:** follow the [simulator README](https://github.com/AbdullahAl-Hajjar/rideau-canal-sensor-simulation#3-installation)
   (create `.env` with the three device connection strings, then run `python sensor_simulator.py`).
6. **Dashboard:** run it locally, or deploy it to App Service, by following the
   [dashboard README](https://github.com/AbdullahAl-Hajjar/rideau-canal-dashboard#3-installation).
7. After about 5 minutes, the first windows appear in Cosmos DB, in Blob Storage and on the dashboard.

## 8. Results and analysis

The results below come from one continuous run of all three sensors: 36 windows (12 per location),
windows ending 03:10 to 04:05 UTC on 13 December 2026 (22:10 to 23:05 Ottawa time).

### 8.1 Screenshots

| | |
|---|---|
| **IoT Hub: the three registered devices** ![](screenshots/01-iot-hub-devices.png) | **IoT Hub: message usage** ![](screenshots/02-iot-hub-metrics.png) |
| **Stream Analytics query (with live input preview)** ![](screenshots/03-stream-analytics-query.png) | **Stream Analytics job: Running, no errors** ![](screenshots/04-stream-analytics-running.png) |
| **Cosmos DB: one document per location per window** ![](screenshots/05-cosmos-db-data.png) | **Blob Storage: `aggregations/2026/12/13/03/`** ![](screenshots/06-blob-storage-files.png) |
| **Dashboard running locally** ![](screenshots/07-dashboard-local.png) | **Dashboard on Azure App Service** ![](screenshots/08-dashboard-azure.png) |

### 8.2 Are the aggregations correct?

I logged every reading the simulator sent and recomputed each window independently (count,
average/min/max ice, average surface temperature, status and document `id`), then compared the result
with the Cosmos DB document Stream Analytics wrote.

* **All 36 windows matched exactly.**
* All `id` values follow `{location}-{windowEnd}`, so a reprocessed window overwrites its document
  instead of duplicating it.
* **Readings per window:**
  * 30 readings (the expected 5 min ÷ 10 s): 30 of the 36 windows.
  * 17 readings: the first window of each sensor, which started mid-window.
  * 29 readings: one window per sensor before the scheduling fix (challenge 4). Every window after the
    fix has 30.

### 8.3 Safety status by location

| Location | Avg ice (range of 5-min averages) | Avg surface temp (range) | Safe | Caution | Unsafe | Status changes |
|---|---|---|---|---|---|---|
| Dow's Lake | 33.0 cm (32.5 to 33.4) | −6.2 °C (−7.2 to −5.5) | 12 | 0 | 0 | 0 |
| Fifth Avenue | 29.1 cm (28.5 to 29.8) | −2.1 °C (−2.7 to −1.2) | 0 | 12 | 0 | 0 |
| NAC | 25.6 cm (25.2 to 26.0) | 0.0 °C (−0.8 to 0.7) | 0 | 6 | 6 | 5 |

* **Dow's Lake** is comfortably Safe: thick ice and a cold surface.
* **Fifth Avenue** stays Caution. Its surface temperature crosses −2 °C, but its ice never averages
  30 cm, so it can't reach Safe.
* **NAC** has enough ice for Caution, but its surface hovers around 0 °C. It flipped between Caution
  and Unsafe 5 times in the hour, which is exactly the location that needs attention. The dashboard's
  overall status follows the worst location, so it showed Unsafe whenever NAC did.

### 8.4 Performance

| Measure | Result |
|---|---|
| Delay from window end to the document in Cosmos DB (`_ts − windowEnd`) | 12 to 16 s (median 13 s) |
| Dashboard `/api/latest` query (3 single-partition `TOP 1` queries) | 3.2 RU |
| Dashboard `/api/history` query (last 60 minutes, all locations) | 3.3 RU |
| Blob archive vs Cosmos DB | 36 JSON lines in 2 hourly files = 36 documents |
| Stream Analytics resource utilization | about 25% of 1/3 streaming unit |

* **Where the delay comes from:** mostly the event-time watermark. With 10 s late-arrival tolerance,
  Stream Analytics waits for that before closing a window. The Belgium Central write adds little.
* **Cost of a refresh:** about 6.5 RU for both queries together. At one refresh every 30 s, a
  serverless account costs cents per month per open dashboard.
* **Cold path:** the archive is complete. Every window in Cosmos DB is also in Blob Storage.

## 9. Challenges and solutions

**1. Cosmos DB had no capacity in North Central US.** The first create failed with `ServiceUnavailable`
("high demand in North Central US"). The Azure for Students subscription is limited to five regions,
so I created the account in **Belgium Central**, which worked immediately, and kept everything else in
North Central US. The trade-off is an extra transatlantic hop for the Stream Analytics writes and the
dashboard reads. The measured end-to-end delay is still only 12 to 16 seconds after each window closes (see
section 8), and the dashboard's queries are single-partition. In production everything would be in one
Canadian region.

**2. New IoT Hubs reject SAS keys.** Registering devices failed with
`IotHub has DisableLocalAuth flag set to true disabling Sas authentication`: new hubs now default to
Microsoft Entra ID only. The device SDK's connection-string authentication and the Stream Analytics IoT
Hub input both need shared access keys, so I enabled local authentication on this hub
(`properties.disableLocalAuth=false`). To limit the risk, every other connection uses a managed
identity instead of a key, and the device keys exist only in the simulator's local `.env` (git-ignored).

**3. Creating the Stream Analytics job from the Windows CLI.** Passing the job definition as JSON to
`az rest` failed, because on Windows `az` runs through a batch file that mangles quotes and newlines.
The `stream-analytics` CLI extension's `input test` command also crashed (`AAZUnknownFieldError`). I
created the job, input and outputs through the ARM REST API, calling the Azure CLI's own Python directly,
and verified the connections by running the pipeline end to end.

**4. Readings per window: 29 instead of 30.** The analysis showed some full 5-minute windows with 29
readings per location. Each sensor waited 10 s *after* each send finished, so its real period was 10 s
plus the send time, and a window occasionally lost a reading. I changed the simulator to send on a
fixed 10-second schedule (`next_send += interval`). Windows after the fix contain exactly 30 readings.
The first window after a restart is partial (e.g. 17), because it only covers part of 5 minutes.

**5. Chart.js charts growing endlessly / collapsing.** In the first version the canvases kept growing
taller, and with only one window the time axis collapsed to a single point. Chart.js needs a
fixed-height, relatively positioned parent for responsive charts, so I wrapped each canvas in a
`.chart-wrap` (300 px). I also pinned the x-axis to "now − 60 min → now", so the threshold lines always
span the full hour.

**6. Event time vs arrival time.** Grouping by the time IoT Hub received a message would put a
delayed reading in the wrong window. The query uses `TIMESTAMP BY [timestamp]` (the sensor's own clock),
with 5 s out-of-order and 10 s late-arrival tolerance. The cost is that Stream Analytics waits for the
watermark to pass before closing each window. That is most of the 12 to 16-second delay after each window,
which is acceptable for a 5-minute summary.

**7. Free-tier IoT Hub quota.** F1 allows 8,000 messages/day, and 3 sensors × 6 messages/min use that in
about 7.4 hours. I ran the simulator in sessions (`--minutes`) for testing and the demo, rather than 24/7.
For production the hub would be S1 (400,000 messages/day per unit).

## 10. AI tools disclosure

Generative AI was used in this project as permitted by the course AI policy.

- **Tool:** Claude (Anthropic), model Claude Opus 5.5, used through Claude Code (an AI coding assistant
  that can also run commands), December 2026.
- **Purpose:** code generation, Azure CLI/REST commands, debugging, and documentation drafts.
- **Extent (AI-generated):**
  - first drafts of `sensor_simulator.py` and its tests, the Stream Analytics query, and the dashboard
    (`server.js`, `lib/status.js`, the front end and its tests)
  - the architecture diagram SVG
  - the verification and analysis scripts
  - drafts of the three READMEs
  - the Azure resources were created by commands the assistant ran, with my approval
- **My own work:**
  - choosing the design: event-time windows, managed identities instead of keys, a serverless Cosmos DB
    partitioned by location, and the per-location baselines that show all three safety states
  - reviewing and testing every component
  - checking the Stream Analytics output against the raw readings (section 8)
  - finding and fixing the issues in section 9
  - taking and checking the screenshots, and recording and narrating the video
- **Verification:**
  - all code runs and its unit tests pass (3 simulator tests, 5 dashboard tests)
  - the query's results were checked window by window against the readings that were actually sent
  - I can explain every part of the code
- Each code file (Python, SQL, JavaScript, HTML, CSS) starts with a comment disclosing AI assistance.

## 11. References

**Libraries**
- Azure IoT Device SDK for Python (`azure-iot-device` 2.14): https://github.com/Azure/azure-iot-sdk-python
- `python-dotenv`: https://github.com/theskumar/python-dotenv
- Express 5: https://expressjs.com/
- Azure Cosmos DB SDK for JavaScript (`@azure/cosmos` 4): https://learn.microsoft.com/javascript/api/overview/azure/cosmos-readme
- Azure Identity for JavaScript (`@azure/identity` 4): https://learn.microsoft.com/javascript/api/overview/azure/identity-readme
- Chart.js 4 and `chartjs-adapter-date-fns`: https://www.chartjs.org/docs/latest/

**Microsoft documentation**
- Send device-to-cloud messages (Python): https://learn.microsoft.com/azure/iot-hub/quickstart-send-telemetry-python
- IoT Hub pricing and quotas (F1 = 8,000 messages/day): https://learn.microsoft.com/azure/iot-hub/iot-hub-devguide-quotas-throttling
- Control access to IoT Hub with Microsoft Entra ID / `disableLocalAuth`: https://learn.microsoft.com/azure/iot-hub/authenticate-authorize-azure-ad
- Stream Analytics windowing functions (tumbling window): https://learn.microsoft.com/azure/stream-analytics/stream-analytics-window-functions
- Stream Analytics time handling (`TIMESTAMP BY`, late arrival, out-of-order): https://learn.microsoft.com/azure/stream-analytics/stream-analytics-time-handling
- Stream Analytics output to Cosmos DB (document ID, upserts): https://learn.microsoft.com/azure/stream-analytics/azure-cosmos-db-output
- Stream Analytics output to Blob Storage (path pattern, line-separated JSON): https://learn.microsoft.com/azure/stream-analytics/blob-storage-azure-data-lake-gen2-output
- Use managed identities to authenticate Stream Analytics outputs: https://learn.microsoft.com/azure/stream-analytics/cosmos-db-managed-identity
- Cosmos DB role-based access control (Built-in Data Reader/Contributor): https://learn.microsoft.com/azure/cosmos-db/nosql/security/how-to-grant-data-plane-role-based-access
- Deploy a Node.js app to App Service (zip deploy): https://learn.microsoft.com/azure/app-service/quickstart-nodejs

**Course**
- R. Mohamed, *CST8916 Final Project Assignment*: https://github.com/ramymohamed10/26F_CST8916_Final_Project_Assignment
- NCC, Rideau Canal Skateway (scenario background): https://ncc-ccn.gc.ca/places/rideau-canal-skateway
