-- Rideau Canal Skateway: Stream Analytics query
-- AI disclosure: written with help from Claude (Anthropic); reviewed and tested by Abdullah Al-Hajjar.
--
-- Input  [iothub-input]  : raw sensor readings from IoT Hub (one every 10 s per location)
-- Output [cosmos-output] : one document per location per 5-minute window, for the dashboard
-- Output [blob-output]   : the same aggregates, archived as line-separated JSON
--                          (path pattern aggregations/{date}/{time})
--
-- Event time is the sensor's own "timestamp" field, not the time IoT Hub received the message,
-- so a reading delayed on the network still lands in the window it was measured in.

WITH WindowAggregates AS (
    SELECT
        location,
        DATEADD(minute, -5, System.Timestamp()) AS windowStart,
        System.Timestamp() AS windowEnd,
        ROUND(AVG(iceThickness), 2)        AS avgIceThickness,
        ROUND(MIN(iceThickness), 2)        AS minIceThickness,
        ROUND(MAX(iceThickness), 2)        AS maxIceThickness,
        ROUND(AVG(surfaceTemperature), 2)  AS avgSurfaceTemperature,
        ROUND(MIN(surfaceTemperature), 2)  AS minSurfaceTemperature,
        ROUND(MAX(surfaceTemperature), 2)  AS maxSurfaceTemperature,
        ROUND(MAX(snowAccumulation), 2)    AS maxSnowAccumulation,
        ROUND(AVG(externalTemperature), 2) AS avgExternalTemperature,
        COUNT(*)                           AS readingCount
    FROM [iothub-input] TIMESTAMP BY [timestamp]
    GROUP BY location, TumblingWindow(minute, 5)
),
WithStatus AS (
    SELECT
        -- Cosmos DB document id: {location}-{timestamp}, e.g. "NAC-2026-12-13T03:15:00.0000000Z".
        -- Writing the same window again (e.g. after a job restart) upserts instead of duplicating.
        CONCAT(location, '-', CAST(windowEnd AS nvarchar(max))) AS id,
        *,
        -- Safety rules from the NCC, applied to the window averages:
        --   Safe    : ice >= 30 cm AND surface <= -2 °C
        --   Caution : ice >= 25 cm AND surface <=  0 °C
        --   Unsafe  : anything else
        CASE
            WHEN avgIceThickness >= 30 AND avgSurfaceTemperature <= -2 THEN 'Safe'
            WHEN avgIceThickness >= 25 AND avgSurfaceTemperature <= 0  THEN 'Caution'
            ELSE 'Unsafe'
        END AS safetyStatus
    FROM WindowAggregates
)

-- Hot path: latest values and the last hour of history for the dashboard
SELECT * INTO [cosmos-output] FROM WithStatus

-- Cold path: every window archived to Blob Storage
SELECT * INTO [blob-output] FROM WithStatus
