# Smart Traffic System — Complete Cloud IoT Integration

## System Architecture

```text
┌─────────────────────────────────────────────────────────────┐
│                     ESP32 Smart Controller                   │
│  • 2x Ultrasonic Sensors (traffic detection)                │
│  • 6x RGB LEDs (traffic lights for 2 roads)                 │
│  • AI Rule Engine (congestion-based timing)                 │
└────────────────────┬────────────────────────────────────────┘
                     │
        ┌────────────┴────────────┬──────────────────┐
        │                         │                  │
   ┌────▼─────┐            ┌─────▼────┐      ┌─────▼────┐
   │ThingSpeak │            │Azure IoT │      │ Local DB │
   │  (Field   │            │   Hub    │      │  (Cache) │
   │  Logging) │            │          │      │          │
   └────┬─────┘            └─────┬────┘      └──────────┘
        │                        │
        │    ┌───────────────────┘
        │    │
        └────┼──────────────────────────┐
             │                          │
        ┌────▼──────────┐         ┌─────▼──────────┐
        │ Stream        │         │  Azure         │
        │ Analytics     │         │  Functions     │
        │ (Real-time    │         │  (AI Logic)    │
        │  aggregation) │         │                │
        └────┬──────────┘         └─────┬──────────┘
             │                          │
             └────────────┬─────────────┘
                          │
        ┌─────────────────▼─────────────────┐
        │   Azure Data Explorer / Cosmos    │
        │   (Time-series storage)           │
        └─────────────────┬─────────────────┘
                          │
        ┌─────────────────▼──────────────────┐
        │    Power BI / Web Dashboard        │
        │  • Real-time traffic heatmap       │
        │  • AI decision timeline            │
        │  • Historical analytics            │
        │  • Congestion alerts               │
        └────────────────────────────────────┘
```

---

## PART 1: Azure IoT Hub Setup

### 1.1 Create Azure IoT Hub

```bash
# Via Azure Portal:
# 1. Create Resource → IoT Hub
# 2. Set name: "Smart-Traffic-iot"
# 3. Set region: East Africa (or your region)
# 4. Standard tier (S1)
```

### 1.2 Register Device

```bash
# In Azure Portal → IoT Hub → Devices → Add Device
# Device ID: traffic-sensor-01
# Authentication type: Symmetric key (auto-generate)
# Primary connection string format:
# HostName=Smart-Traffic-iot.azure-devices.net;
# SharedAccessKeyName=owner;
# SharedAccessKey=<your-key>
```

### 1.3 Get Device Credentials

```text
MQTT Connection Details:
- Hostname: Smart-Traffic-iot.azure-devices.net
- Port: 8883 (MQTT over TLS)
- Topic: devices/{deviceId}/messages/events/
```

**Update in `src/main.cpp` lines 45-56:**

```cpp
const char* azureHost = "Smart-Traffic-iot.azure-devices.net";
const char* deviceId  = "traffic-sensor-01";
const char* mqttUsername = 
  "Smart-Traffic-iot.azure-devices.net/traffic-sensor-01/?api-version=2018-06-30";
// Generate SAS token: https://github.com/Azure/azure-iot-sdk-c/wiki/Certificates-and-thumbprints
const char* mqttPassword = "SharedAccessSignature sr=Smart-Traffic-iot.azure-devices.net%2Fdevices%2Ftraffic-sensor-01&sig=<base64-sig>&se=<unix-timestamp>";
```

---

## PART 2: Azure Stream Analytics (Real-time Processing)

### 2.1 Create Stream Analytics Job

```bash
# Azure Portal → Stream Analytics Job
# Input: Azure IoT Hub (Smart-Traffic-iot)
# Output: Azure Data Explorer or Blob Storage
```

### 2.2 Query for Aggregation & Anomaly Detection

```sql
-- Real-time aggregation every 30 seconds
SELECT
    System.Timestamp as EventTime,
    device,
    AVG(distanceA_cm) as avgDistanceA,
    AVG(distanceB_cm) as avgDistanceB,
    AVG(CAST(greenA_sec as bigint)) as avgGreenA,
    AVG(CAST(greenB_sec as bigint)) as avgGreenB,
    MAX(systemAlert) as hasAlert,
    COUNT(*) as MessageCount
INTO [AzureDataExplorer]
FROM [IoTHub] TIMESTAMP BY EventTime
GROUP BY 
    device,
    TumblingWindow(second, 30)

-- Anomaly Detection (sudden congestion spikes)
SELECT
    System.Timestamp as AlertTime,
    device,
    distanceA_cm,
    distanceB_cm,
    'CONGESTION_SPIKE' as AlertType
INTO [AlertQueue]
FROM [IoTHub]
WHERE systemAlert = 1 AND distanceA_cm < 10
```

---

## PART 3: Azure Functions (AI Decision Processing)

### 3.1 Function Endpoint

**Create HTTP-triggered Azure Function:**

```csharp
using System;
using Microsoft.Azure.WebJobs;
using Microsoft.Extensions.Logging;
using Newtonsoft.Json;

public static class TrafficAnalytics
{
    [FunctionName("AnalyzeTraffic")]
    public static void Run(
        [QueueTrigger("traffic-alerts")] TrafficMessage msg,
        [CosmosDB("traffic-db", "decisions", ConnectionStringSetting = "CosmosDbConnection")] IAsyncCollector<dynamic> decisions,
        ILogger log)
    {
        log.LogInformation($"Processing traffic data: {msg.device}");
        
        var decision = new
        {
            id = Guid.NewGuid().ToString(),
            timestamp = DateTime.UtcNow,
            device = msg.device,
            distanceA = msg.distanceA_cm,
            distanceB = msg.distanceB_cm,
            recommendedGreenA = CalculateOptimalTiming(msg.distanceA_cm, msg.avgDistA_cm, DateTime.Now.Hour),
            recommendedGreenB = CalculateOptimalTiming(msg.distanceB_cm, msg.avgDistB_cm, DateTime.Now.Hour),
            congestionLevel = msg.systemAlert == 1 ? "HIGH" : "NORMAL",
            historicalTrend = AnalyzeTrend(msg)
        };
        
        decisions.AddAsync(decision);
    }
    
    private static int CalculateOptimalTiming(int currentDist, float avgDist, int hour)
    {
        // AI Logic: base time + historical bonus + peak multiplier
        int baseTime = currentDist < 15 ? 12 : currentDist < 30 ? 9 : currentDist < 60 ? 6 : 4;
        float bonus = avgDist < 20 ? 2.0f : avgDist < 40 ? 1.0f : 0.0f;
        float[] peakMult = { 0.3f, 0.2f, 0.2f, 0.2f, 0.3f, 0.5f, 0.8f, 1.5f, 2.0f, 1.6f, 1.2f, 1.1f,
                            1.3f, 1.2f, 1.0f, 1.0f, 1.4f, 1.9f, 1.7f, 1.3f, 1.0f, 0.8f, 0.6f, 0.4f };
        float secs = (baseTime + bonus) * peakMult[hour];
        secs = secs < 3 ? 3 : secs > 20 ? 20 : secs;
        return (int)(secs * 1000);
    }
    
    private static string AnalyzeTrend(TrafficMessage msg)
    {
        if (msg.avgDistA_cm < 20 && msg.avgDistB_cm < 20) return "SEVERE_CONGESTION";
        if (msg.avgDistA_cm < 40 || msg.avgDistB_cm < 40) return "MODERATE_CONGESTION";
        return "LIGHT_TRAFFIC";
    }
}

public class TrafficMessage
{
    [JsonProperty("device")]
    public string device { get; set; }
    [JsonProperty("distanceA_cm")]
    public int distanceA_cm { get; set; }
    [JsonProperty("distanceB_cm")]
    public int distanceB_cm { get; set; }
    [JsonProperty("greenA_sec")]
    public int greenA_sec { get; set; }
    [JsonProperty("greenB_sec")]
    public int greenB_sec { get; set; }
    [JsonProperty("avgDistA_cm")]
    public float avgDistA_cm { get; set; }
    [JsonProperty("avgDistB_cm")]
    public float avgDistB_cm { get; set; }
    [JsonProperty("hour")]
    public int hour { get; set; }
    [JsonProperty("systemAlert")]
    public int systemAlert { get; set; }
}
```

---

## PART 4: Power BI Dashboard Setup

### 4.1 Connect Power BI to Azure Data Explorer

1. **Power BI Desktop**:
   - Get Data → Azure Data Explorer
   - Cluster: [https://smarttraffic.kusto.windows.net](https://smarttraffic.kusto.windows.net)
   - Database: traffic_analytics
   - Table: traffic_events

### 4.2 Dashboard Visualizations

#### Page 1: Real-Time Monitor

- **Line Chart**: Distance trend (Road A vs Road B, last 24 hours)
- **KPI Card**: Current congestion level (GREEN/YELLOW/RED)
- **Gauge Chart**: Green light duration (Road A, Road B)
- **Table**: Latest 10 sensor readings

#### Page 2: AI Insights

- **Area Chart**: Peak multiplier factor across 24 hours
- **Stacked Column**: Green time allocation by hour
- **Bubble Chart**: Distance vs Decision Time
- **Card**: Total alerts today

#### Page 3: Historical Analytics

- **Heatmap**: Traffic density by hour and day
- **Funnel Chart**: Congestion severity progression
- **Matrix**: Average green time by hour (Road A/B)
- **Scatter**: Correlation between distance and green time

### 4.3 Create Alerts

1. Power BI → Settings → Data alerts
2. Alert when: `systemAlert = 1` (Congestion detected)
3. Send notification to: Email/Teams

---

## PART 5: ThingSpeak Integration (Backup Dashboard)

### 5.1 ThingSpeak Fields (Already configured)

- **Field 1**: Road A distance (cm)
- **Field 2**: Road B distance (cm)
- **Field 3**: Road A green time (sec)
- **Field 4**: Road B green time (sec)
- **Field 5**: Congestion alert (0/1)

### 5.2 Create Visualizations

```text
ThingSpeak App → Plugins:
- Gauge: Field 5 (Alert status)
- Line Chart: Fields 1 & 2 (Traffic trend)
- Numeric Display: Fields 3 & 4
- React: IF(field5==1) THEN email alert
```

---

## PART 6: Unified Web Dashboard (Optional Custom)

### 6.1 Setup with Node.js + Socket.io

```bash
# Install dependencies
npm install express socket.io azure-iothub dotenv

# Create dashboard server
```

### 6.2 Real-time Updates

- WebSocket connection to Azure IoT Hub
- Live map visualization with traffic flow
- Historical data from Azure Data Explorer
- AI decision timeline

---

## PART 7: Complete Data Flow

### 7.1 Telemetry Pipeline

```text
ESP32 (every 5 seconds)
  ↓
  ├→ ThingSpeak (every 15 sec)
  ├→ Azure IoT Hub (MQTT)
  │   ↓
  │   ├→ Stream Analytics (aggregate, detect anomalies)
  │   │   ↓
  │   │   └→ Azure Data Explorer (time-series storage)
  │   │
  │   └→ Azure Functions (AI processing)
  │       ↓
  │       └→ Cosmos DB (decisions)
  │
  └→ Local Cache (fallback)

Dashboard Queries:
  Power BI ←→ Azure Data Explorer
  ThingSpeak Web ←→ ThingSpeak API
  Web App ←→ Azure Functions REST API
```

### 7.2 AI Decision Flow

```text
Sensor Reading (distanceA, distanceB)
  ↓
Rule 1: Distance → Base Green Time
  (15cm: 12s, 30cm: 9s, 60cm: 6s, else: 4s)
  ↓
Rule 2: Historical Avg → Bonus Seconds
  (avg<20cm: +2s, avg<40cm: +1s)
  ↓
Rule 3: Time-of-Day → Multiplier
  (8AM: 2.0×, 2AM: 0.2×, etc.)
  ↓
Final Green Time = (Base + Bonus) × Multiplier
  Clamped to [3s, 20s]
  ↓
Azure Functions confirm & store decision
```

---

## PART 8: Testing & Validation

### 8.1 Test Data Flow

```bash
# Monitor IoT Hub messages
az iot hub monitor-events --hub-name Smart-Traffic-iot --device-id traffic-sensor-01

# Query Stream Analytics
SELECT TOP 10 * FROM traffic_events ORDER BY EventTime DESC

# Check Azure Functions logs
func azure functionapp logstream smart-traffic-ai-func
```

### 8.2 Verify Dashboard

1. **Power BI**: Should show real-time data points every 30 seconds
2. **ThingSpeak**: Fields updated every 15 seconds
3. **Azure**: Data Explorer has records with proper timestamps
4. **Alerts**: Congestion alerts trigger when distance < 15 cm

---

## PART 9: Production Deployment

### 9.1 Security

- [ ] Regenerate Azure SAS tokens (expiring tokens)
- [ ] Enable IoT Hub diagnostics
- [ ] Use Azure Key Vault for credentials
- [ ] Enable TLS 1.2+ only

### 9.2 Monitoring

- [ ] Application Insights for function performance
- [ ] Log Analytics for device health
- [ ] Custom metrics for traffic patterns

### 9.3 Scaling

- [ ] Scale Stream Analytics to 6+ Streaming Units
- [ ] Use Azure Cosmos DB partitioning by device
- [ ] Enable Data Explorer auto-scaling

---

## PART 10: Key Metrics Tracked

| Metric                  | Source                    | Frequency        | Purpose                      |
|---------|---------|-----------|----------|
| Distance (cm)           | Ultrasonic Sensor         | Real-time        | Traffic detection            |
| Green Time (s)          | AI Algorithm              | Per cycle        | Light control                |
| Peak Multiplier         | Time-of-day table         | Per hour         | Rush hour adjustment         |
| Historical Avg (cm)     | Rolling avg (5 readings)  | Real-time        | Trend analysis               |
| Congestion Alert        | Logic (distance < 15 cm)  | Real-time        | Emergency response           |
| Message Latency         | MQTT timestamp            | Per message      | System health                |

---

## Quick Start Checklist

- [ ] Create Azure IoT Hub
- [ ] Register traffic-sensor-01 device
- [ ] Update `src/main.cpp` with credentials
- [ ] Create Stream Analytics job
- [ ] Deploy Azure Functions
- [ ] Connect Power BI to Data Explorer
- [ ] Test end-to-end data flow
- [ ] Setup email alerts
- [ ] Deploy to ESP32
- [ ] Verify dashboard updates

---

For questions or issues, refer to [Azure IoT documentation](https://learn.microsoft.com/en-us/azure/iot-hub/).
