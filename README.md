# RotorWind GmbH - Temperature Monitoring System

Source files for the DLBINGDABD01 assignment prototype.

![Full grafana dashboard](assets/grafana-dashboard-full.png)

## Services

| Service         | Service-Name      | Docker-Image                        |
| --------------- | ----------------- | ----------------------------------- |
| Kafka           | kafka             | apache/kafka-native:3.9.0           |
| InfluxDB        | influxdb          | influxdb:2.7                        |
| Telegraf        | telegraf          | telegraf:1.34.3-alpine              |
| Grafana         | grafana           | grafana/grafana:latest              |
| Rotor Simulator | simulate-rotor    | Custom Build (rotor-sim.Dockerfile) |
| Kafka UI        | kafka-ui          | kafbat/kafka-ui:main                |
| Kafka Init      | kafka-init-topics | apache/kafka:3.9.0                  |

## Usage

```bash
# Start full stack (5 rotor simulators + monitoring)
mise run start

# View logs
mise run rotor-logs

# Stop everything
mise run stop
```

## Access

- Grafana Dashboard: http://localhost:3000 (admin/admin)
- Kafka UI: http://localhost:8081
- InfluxDB: http://localhost:8086 (admin/adminadmin)
