# Weather Monitoring System — Carinthia, Austria

A near-real-time data engineering pipeline that collects, processes, and monitors weather data from five meteorological stations in Carinthia (Kärnten), Austria, using the GeoSphere Austria API.

The system combines automated data collection, event streaming, historical data ingestion, data quality validation, and threshold-based weather monitoring.

The processed weather data can support several practical applications:

- Municipalities: monitoring weather conditions and identifying threshold violations.
- Tourism businesses: comparing weather conditions across different locations.
- Energy providers: analysing historical temperature trends to support seasonal demand planning.
- Data analysts: evaluating weather data quality and identifying missing measurements.

The project focuses on building a reliable and reproducible data pipeline that provides a structured foundation for further analytical applications.

## Architecture

```mermaid
graph LR
    A[GeoSphere Austria API] --> B[producer.py]
    B --> C[Apache Kafka]
    C --> D[consumer.py]
    D --> E[(MongoDB raw)]
    E --> F[transformer.py]
    F --> G[(MongoDB processed)]
    G --> H[alert.py]
    H --> J[(MongoDB alerts)]
    I[backfill.py] --> E

    B -.-> K[(System Health)]
    D -.-> K
    F -.-> K
    H -.-> K

    K --> L[dashboard.py]
    J --> L
```

The pipeline consists of two data ingestion paths:

- Live data ingestion through Apache Kafka at 10-minute intervals.
- Historical data ingestion directly into MongoDB using the backfill module.

Both paths share the same transformation and data quality validation process.

An on-demand terminal dashboard provides an overview of component health based on heartbeat timestamps and displays active weather alerts.

## Monitored Stations

| Station ID | Name | Region |
|------------|------|--------|
| 6 | Bad Bleiberg | Carinthia |
| 62 | Millstatt | Carinthia |
| 100 | Villach Stadt | Carinthia |
| 150 | Spittal an der Drau | Carinthia |
| 19911 | Hermagor | Carinthia |

The monitored stations can be configured in `config/config.yaml`.

## Prerequisites

- Docker Desktop with Docker Compose
- Git
- Internet connection to access the GeoSphere Austria API
- Python 3.10+ (only required for local development and testing)

## Installation & Setup

### 1. Clone the repository

```bash
git clone https://github.com/MaksL10/geosphere-austria-weather-data-pipeline.git
cd geosphere-austria-weather-data-pipeline
```

### 2. Configure environment variables

Create a local `.env` file using the provided configuration template:

```bash
cp .env.example .env
```

The default configuration is sufficient for running the pipeline with Docker Compose.

MongoDB and Kafka connection addresses are automatically configured within the Docker network.

### 3. Start Docker services

```bash
docker compose up -d --build
```

This starts all six services:

- MongoDB: raw data, processed data, alerts and system health.
- Apache Kafka: message streaming.
- Producer: automated weather data retrieval.
- Consumer: ingestion of Kafka messages into MongoDB.
- Transformer: data transformation and quality validation.
- Alert: monitoring of configured weather thresholds.

### 4. Verify running services

```bash
docker compose ps
```

Monitor the application logs:

```bash
docker compose logs -f
```

### 5. Stop the pipeline

```bash
docker compose stop
```

Stored weather data is preserved in a persistent Docker volume and remains available after restarting the application.

### Optional: Local Python environment

For local development and unit testing, install the Python dependencies:

```bash
pip install -r requirements.txt
```


## Configuration

All main pipeline settings are managed in `config/config.yaml`:

- API endpoint and retrieval interval
- Station IDs and names
- Weather parameters to collect
- Quality flags for data validation
- Weather alert thresholds

Example alert thresholds:

```yaml
alerts:
  temperature:
    max: 35
    min: -15
  wind:
    ffam_max: 60
    ffx_max: 90
  precipitation:
    rr_max: 30
  snow:
    sh_max: 100
```

The configuration allows users to adjust monitored stations, selected weather parameters and alert thresholds without modifying the Python source code. Configuration changes require rebuilding and restarting the affected Docker services.

## Running the Pipeline

### Live Data Collection

The recommended way to run the complete pipeline is with Docker Compose.

Weather data is retrieved at 10-minute intervals. The requested time window is shifted one hour into the past to account for the publication delay of the GeoSphere Austria API.

### Historical Backfill

Historical weather data can be loaded independently of the live data collection process.

With the Docker services running, execute:

```bash
docker compose exec transformer python src/backfill.py
```

By default, the backfill retrieves weather data for the last 180 days.

If the estimated amount of requested data exceeds the API limit of 1,000,000 values per request, the requested period is divided into consecutive 30-day chunks.

Custom historical periods can also be requested:

```bash
docker compose exec transformer python -c "from src.backfill import get_all_data; from datetime import date; get_all_data(date(2026, 6, 1), date(2026, 6, 30))"
```

Historical data is stored in the raw MongoDB collection and processed automatically by the transformer.

Overlapping measurements are prevented from creating duplicate records in the processed collection.

### Local Development

For development and debugging, individual Python modules can also be executed manually, provided that MongoDB and Kafka are accessible from the local Python environment.


## Alert System

The alert service monitors the latest processed weather measurement per station and checks whether configured thresholds have been exceeded.

The system uses a state-based approach to avoid repeated alerts:

- **WARNUNG:** An alert is triggered when a configured threshold is exceeded.
- **ENTWARNUNG:** An alert is resolved when the measured value returns to the normal range.
- No repeated alerts are generated while the same threshold violation remains active.

Measurements with missing or invalid values are skipped during threshold evaluation.

All alerts are stored in the `alert_collection` MongoDB collection:

- `active: true` — active threshold violation.
- `active: false` — resolved threshold violation.

Alert messages are also available in the application logs:

```bash
docker compose logs -f alert
```

Active weather alerts can also be displayed using the terminal dashboard:

```bash
docker compose exec transformer python src/dashboard.py
```

The dashboard displays the station ID, weather parameter and measured value for each active alert. If no active alerts are stored, the dashboard displays a corresponding message.

### Practical Application

Municipalities can use the stored alerts to identify potentially critical weather conditions, such as extreme temperatures, heavy precipitation or strong winds.

Historical alerts can also support retrospective analysis of weather-related events.

The alert system provides configurable threshold monitoring and is not a replacement for official weather warnings. External notifications, such as email or SMS, are not currently implemented.


## Data Quality

The transformer validates weather measurements using the quality flags provided by the GeoSphere Austria API.

### Quality Flag Validation

Valid quality flags are defined in `config/config.yaml`.

During transformation:

- Measurements with valid quality flags are retained.
- Measurements with invalid or missing quality flags are replaced with `null`.
- Original quality flags are preserved in the processed records.
- Original API responses remain available in the raw collection.

This approach prevents invalid measurements from distorting analytical results while preserving the original data for further investigation.

### Duplicate Prevention

A unique compound index on `station_id` and `timestamp` ensures that only one processed record exists per station and timestamp.

This is particularly important when historical backfill periods overlap with previously collected weather data.

### Missing Values

Missing or invalid measurements are stored as `null` rather than zero.

For example, a missing temperature measurement must not be interpreted as a temperature of 0°C.

Analytical queries can exclude missing values when calculating averages, minimums and maximums.

### Data Quality Limitations

The validation process relies on the quality flags provided by the data source.

Missing timestamps caused by interrupted data collection or unavailable API data are not automatically detected or recovered.

Historical backfill can be used to retrieve missing periods when the corresponding data is available from the API.


## Reliability & Monitoring

The pipeline includes several mechanisms to improve operational reliability and support troubleshooting.

### Error Handling

API requests use a timeout of 30 seconds to prevent indefinite waiting during network operations.

Request failures and exceptions are reported in the application logs.

Docker Compose is configured to restart Python services if they terminate with an error.

### Persistent Data Storage

MongoDB uses a persistent Docker volume to preserve stored weather data, processed records and alerts across container restarts.

Raw and processed data are stored separately, allowing historical data to be reprocessed if necessary.

### System Health Monitoring

The following pipeline components write heartbeat information to the `system_health` MongoDB collection:

- Producer
- Consumer
- Transformer
- Alert service

Each heartbeat contains the component name, status and timestamp of the last successful heartbeat update.

The transformer and alert service update their heartbeats after completing a processing cycle, even when no new weather measurements are available.

### Checking System Health

Open the MongoDB shell:

```bash
docker compose exec mongodb mongosh city_database
```

Display the latest heartbeat information:

```javascript
db.system_health.find()
```

Application logs can also be inspected individually:

```bash
docker compose logs producer
docker compose logs consumer
docker compose logs transformer
docker compose logs alert
```

### Terminal Dashboard

The terminal dashboard provides an on-demand overview of component activity and active weather alerts.

To start the dashboard, execute:

```bash
docker compose exec transformer python src/dashboard.py
```

Component status is determined by the time elapsed since the last recorded heartbeat:

| Status | Time since last heartbeat |
|--------|---------------------------|
| Running | Less than 15 minutes |
| Idle | 15 to less than 60 minutes |
| Down | 60 minutes or more |
| Never started | No heartbeat recorded |

Heartbeat timestamps are handled consistently in UTC.

The dashboard simplifies operational monitoring without requiring direct MongoDB queries.

### Monitoring Limitations

Heartbeat timestamps provide information about component activity but do not guarantee end-to-end data availability or completeness.

The dashboard evaluates heartbeat timestamps when executed. It does not continuously monitor component activity or automatically send notifications when a component becomes unavailable.

The displayed component status is based on heartbeat age rather than direct process inspection.

External monitoring platforms, web-based dashboards and high-availability infrastructure are not currently implemented.


## Use Cases & Example Queries

The processed weather data can support operational monitoring, historical analysis and data-driven decision-making.

The following examples demonstrate how different users can benefit from the available data using MongoDB queries.

To execute the examples, open the MongoDB shell:

```bash
docker compose exec mongodb mongosh city_database
```

The examples require processed weather data. After a fresh installation, wait until the first measurements have been processed. Historical analysis additionally requires sufficient historical data loaded through the backfill module.

### Use Case 1: Regional Weather Comparison

**Target users:** Tourism businesses and regional operators.

**Objective:** Compare current temperature measurements across monitored locations to support outdoor activity planning.

Retrieve the latest available measurement timestamp:

```javascript
const latestTimestamp = db.weather_processed
    .find()
    .sort({timestamp: -1})
    .limit(1)
    .next()
    .timestamp
```

Compare valid temperature measurements across stations:

```javascript
db.weather_processed.find(
    {
        timestamp: latestTimestamp,
        tl: {$type: "number"}
    },
    {
        _id: 0,
        station_id: 1,
        timestamp: 1,
        tl: 1
    }
).sort({tl: -1})
```

Using the same timestamp ensures that the comparison refers to the same observation period.

The results can help identify warmer and colder locations across the monitored region.

### Use Case 2: Historical Temperature Analysis

**Target users:** Energy providers and facility managers.

**Objective:** Analyse monthly temperature trends to support seasonal heating and cooling demand planning.

Calculate monthly average, minimum and maximum temperatures for Villach Stadt (station ID 100):

```javascript
db.weather_processed.aggregate([
    {
        $match: {
            station_id: "100",
            tl: {$type: "number"}
        }
    },
    {
        $group: {
            _id: {$substrBytes: ["$timestamp", 0, 7]},
            avg_temperature: {$avg: "$tl"},
            min_temperature: {$min: "$tl"},
            max_temperature: {$max: "$tl"},
            measurements: {$sum: 1}
        }
    },
    {
        $sort: {_id: 1}
    }
])
```

The results provide an overview of seasonal temperature changes.

The number of measurements provides additional context when interpreting monthly statistics, especially for incomplete months.

This analysis supports planning but does not directly predict energy consumption.

### Use Case 3: Weather Alert Monitoring

**Target users:** Municipalities and infrastructure operators.

**Objective:** Identify active weather threshold violations and review historical alerts.

Retrieve active alerts:

```javascript
db.alert_collection.find({active: true})
```

Retrieve resolved alerts:

```javascript
db.alert_collection.find({active: false})
```

Active alerts can support operational awareness, while resolved alerts provide information for retrospective analysis.

### Use Case 4: Data Quality Assessment

**Target users:** Data analysts and data engineers.

**Objective:** Evaluate temperature data completeness for Villach Stadt (station ID 100).

Count all available processed records:

```javascript
db.weather_processed.countDocuments({
    station_id: "100"
})
```

Count valid numeric temperature measurements:

```javascript
db.weather_processed.countDocuments({
    station_id: "100",
    tl: {$type: "number"}
})
```

Count records with missing or null temperature values:

```javascript
db.weather_processed.countDocuments({
    station_id: "100",
    tl: null
})
```

Temperature value completeness can be calculated as:

Valid temperature measurements / Total records * 100

This metric describes the completeness of temperature values within existing records. It does not account for entirely missing timestamps.

### Access to Analytical Results

The current implementation provides access to weather data and analytical results through MongoDB queries and application logs.

The current implementation provides access to weather data and analytical results through MongoDB queries. Component health information and active weather alerts are available through the terminal dashboard, while application logs support operational monitoring and troubleshooting.



## Project Structure

```text
geosphere-austria-weather-data-pipeline/
├── config/
│   └── config.yaml          # Pipeline configuration
├── notebooks/               # Jupyter notebooks
├── src/
│   ├── producer.py          # GeoSphere API → Kafka
│   ├── consumer.py          # Kafka → MongoDB raw
│   ├── transformer.py       # Data transformation and validation
│   ├── backfill.py          # Historical data ingestion
│   ├── alert.py             # Weather threshold monitoring
│   └── dashboard.py         # Terminal-based health and alert dashboard
├── tests/
│   ├── conftest.py          # Pytest fixtures
│   ├── test_transformer.py  # Transformation and validation tests
│   └── test_backfill.py     # API limits and chunking tests
├── .env.example             # Environment configuration template
├── .gitignore               # Git exclusion rules
├── Dockerfile               # Python container image
├── docker-compose.yml       # Container orchestration
├── requirements.txt         # Python dependencies
└── README.md                # Project documentation
```

## Testing

### Unit Tests

The project uses pytest to verify selected transformation and historical data ingestion functions.

The tests cover:

- Transformation of raw weather data into individual records.
- Preservation of weather quality flags.
- Handling of invalid quality flags.
- Handling of missing quality flags.
- Calculation of API request limits.
- Continuity of historical backfill chunks.
- Correct end boundaries of historical backfill periods.

To execute the tests locally, install the Python dependencies:

```bash
pip install -r requirements.txt
```

Run the test suite:

```bash
pytest tests/ -v
```

All 11 unit tests passed during project validation.

### Manual Integration Testing

The following functionality was additionally verified during manual integration testing:

- Startup of all six Docker services.
- End-to-end data flow from the GeoSphere Austria API through Kafka to MongoDB.
- Transformation and storage of incoming weather measurements.
- Historical backfill and processing of missing historical periods.
- Duplicate prevention in the processed collection.
- Heartbeat updates during processing and idle cycles.
- Alert activation and resolution using temporarily adjusted temperature thresholds.
- Execution of analytical MongoDB queries.
- Terminal dashboard execution and component health display
- Timezone-aware processing of heartbeat timestamps
- Dashboard output when no active weather alerts are present

The original temperature thresholds were restored after alert testing.

### Testing Limitations

The current automated test suite focuses on selected data transformation and backfill functions.

End-to-end integration tests are performed manually. Automated integration tests, load tests and continuous integration are not currently implemented.

### Clean Installation Test

A clean installation was tested using a newly cloned GitHub repository and a separate Docker volume.

The following steps were successfully validated:

- Repository cloning and environment configuration using `.env.example`
- Docker image building and container startup
- Automatic creation of the unique MongoDB index
- End-to-end processing of live weather data
- Historical data backfill using a custom date range
- Component heartbeat updates
- Execution of all four analytical use case queries
- Container shutdown without data loss

The terminal dashboard was subsequently corrected and tested separately in the original project environment.


## Data Source
Weather data is provided by GeoSphere Austria via the [GeoSphere Austria Data Hub](https://data.hub.geosphere.at/).

- Endpoint: `klima-v2-10min` (10-minute historical climate data)
- API limit: 1,000,000 values per request
- Rate limit: 5 requests/second, 240 requests/hour

## Limitations & Future Improvements

The current implementation provides a functional data engineering pipeline for weather data collection, transformation, monitoring and analytical access.

The following limitations and potential improvements have been identified.

### User Accessibility

- Develop a web-based dashboard to complement the existing terminal dashboard and provide non-technical users with access to weather data, historical trends and active alerts.
- Provide visual comparisons of weather conditions and historical temperature trends.
- Extend the alert system with external notifications.

### Data Quality and Reliability

- Implement automated detection of missing timestamps.
- Introduce automated recovery of missing historical data.
- Extend data quality metrics to include temporal completeness.
- Support updates to previously stored measurements when corrected observations become available from the data source.

### Operational Monitoring

- Extend the existing on-demand heartbeat evaluation with continuous monitoring and automated failure notifications.
- Introduce monitoring dashboards and operational metrics.
- Improve retry mechanisms for temporary service failures.

### Software Architecture and Testing

- Centralize MongoDB connection management in a shared module.
- Extend automated test coverage.
- Introduce automated end-to-end integration tests.
- Evaluate pipeline performance through load testing.

### Scalability and Security

The current architecture is designed for a limited number of weather stations and runs on a single Docker host.

Future production deployments would require additional evaluation of scalability, authentication, network security and high availability.


## Academic Context
This project was developed as part of the Project: Data Engineering module at [IU International University of Applied Sciences](https://www.iu.de/).