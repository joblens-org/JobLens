# JobLens Trigger Service

The JobLens Trigger Service is a Flask-based RESTful API service that provides HTTP interface and configuration management capabilities for the JobLens job monitoring system. It acts as the frontend gateway for the JobLens C++ core service, supporting job management, metric queries, dynamic configuration updates, and more.

## Key Features

### 1. Service Registration & Discovery
- Automatic instance registration with the service registry
- Multi-instance load balancing and service discovery
- Health checks and automatic failover

### 2. Configuration Management
- Supports local YAML config files and etcd distributed configuration
- Real-time configuration change monitoring and dynamic updates
- Configuration change callback mechanism for hot reloading

### 3. Job Management API
- Add and remove jobs
- Supports both standard jobs and HTCondor jobs
- Batch job queries and status monitoring

### 4. Metrics Export
- Prometheus-format monitoring metrics (`/metrics` endpoint)
- Real-time job performance data (CPU, memory, I/O, network, etc.)
- Performance statistics for collectors and writers

### 5. System Administration
- Service health status checks
- Remote version upgrades (with token authentication)
- RPC communication status monitoring

### 6. HTCondor Integration
- Automatic discovery and monitoring of Condor jobs
- Dynamic job addition via job slots
- Condor job status synchronization

## Quick Start

### Requirements
- Python 3.8+
- JobLens core service installed and running
- Optional: etcd v3+ (for distributed configuration management)

### Install Dependencies
```bash
cd trigger
pip install -r requirements.txt
```

### Start the Service
```bash
# Direct launch (development)
python app.py

# Launch with Gunicorn (production)
gunicorn --config gunicorn.conf.py trigger.app:app
```

### Verify the Service
```bash
# Check service health (public endpoint)
curl http://127.0.0.1:7592/joblens/healthy

# Get Prometheus metrics (public endpoint)
curl http://127.0.0.1:7592/metrics

# Every other endpoint requires the trigger token
curl -H "Authorization: Bearer $JOBLENS_TRIGGER_TOKEN" \
     http://127.0.0.1:7592/joblens/jobs
```

## Configuration

### Main Config File
The Trigger service has its own configuration file (see `trigger/config.example.yaml`).
When deployed via RPM, the config is at `/etc/JobLens/trigger/config.yaml`.
The Trigger also reads the JobLens core configuration at `/etc/JobLens/config.yaml`
(via `JOBLENS_CONFIG_PATH` env var) for `lens_config.rpc_socket_path`.

Key configuration items include:

```yaml
lens_config:
  rpc_socket_path: /var/JobLens/rpc.sock  # RPC communication socket path
  rpc_timeout: 5                          # RPC call timeout (seconds)
```

### Environment Variables
- `JOBLENS_TRIGGER_TOKEN`: Bearer token required by every endpoint except `/`, `/metrics`, `/trigger/health`, `/joblens/healthy`. If unset, protected endpoints fail closed (503). The RPM generates one in `/etc/JobLens/secrets.env` (0600, root-only) on install/upgrade if the file does not exist; the systemd unit loads it.
- `JOBLENS_TRIGGER_AUTH`: `on` (default) or `off`. `off` is for tests only and logs a warning.
- Listen address: `service.host` / `service.port` in the trigger config (default `127.0.0.1:7592`). `JOBLENS_TRIGGER_BIND` overrides the whole address; `JOBLENS_HOST` / `JOBLENS_PORT` override the configured host and port.
- `JOBLENS_ETCD_CA_CERT` / `JOBLENS_ETCD_CERT_KEY` / `JOBLENS_ETCD_CERT_CERT` / `JOBLENS_ETCD_USER` / `JOBLENS_ETCD_PASSWORD`: etcd mTLS and credentials. etcd requires TLS by default; `JOBLENS_ETCD_TLS_REQUIRED=off` allows plaintext explicitly (not recommended).
- `JOBLENS_RESTART_DEBOUNCE_SECONDS`: minimum interval between core restarts triggered by config changes (default 10).

### Service Registry Configuration
- Registry address: `http://your-registry-host:8080` (configured via `REGISTRY_URL` environment variable)
- Service port: `7592`
- Auto-registration: Automatically registers with the registry on startup

## API Reference

### Health Check
```bash
GET /joblens/healthy
```
Returns the health status of the JobLens service.

### Prometheus Metrics
```bash
GET /metrics
```
Returns Prometheus-format monitoring metrics, including job status, resource usage, etc.

### Job Management

#### Add/Remove Job
```bash
POST /joblens/job
Content-Type: application/json

{
  "opt": "add",           # Operation type: "add" or "remove"
  "type": "job.common",   # Job type: "job.common" or "job.condor"
  "JobID": 12345,         # Job ID
  "JobPIDs": [6789],      # Process PID list
  "Lens": ["cpumem_collector", "new_io_usage_collector", "net_collector"]  # Collectors to use
}
```

#### Add Condor Job
```bash
POST /joblens/condor_job
Content-Type: application/json

{
  "opt": "add",           # Currently only "add" is supported
  "slot": "slot1",        # Condor job slot name
  "JobID": 12345,         # Job ID
  "Lens": ["cpumem_collector"]  # Collectors to use
}
```

#### Query Job Information
```bash
GET /joblens/jobs                    # List all jobs
GET /joblens/jobs/count              # Get total job count
GET /joblens/jobs/{job_id}           # Get details for a specific job
```

### RPC Functions

#### RPC Health Check
```bash
GET /joblens/rpc/health
```
Checks RPC server health status, returning detailed service status and latency.

#### Get Available Functions
```bash
GET /joblens/rpc/functions
```
Retrieves the list of all registered available methods on the RPC server.

### Performance Statistics

#### Collector Performance
```bash
GET /joblens/collectors/perf
```
Gets performance statistics for all collectors.

#### Writer Performance
```bash
GET /joblens/writers/perf
```
Gets performance statistics for all writers.

#### Writer Information
```bash
GET /joblens/writers/{writer_name}/info
```
Gets basic information and configuration for a specific writer.

### System Administration

#### Configuration Update
```bash
POST /joblens/config/update
```
Manually triggers a configuration update (invokes the configuration manager's callbacks).

## Deployment Guide

### RPM Deployment (Recommended)

The Trigger is now packaged together with the JobLens Core Agent in a **unified RPM** built by `scripts/build-unified-rpm.sh`.

```bash
# Build the unified RPM (contains both Core Agent + Trigger)
bash scripts/build-unified-rpm.sh

# Install the unified RPM
sudo rpm -ivh ~/rpmbuild/RPMS/x86_64/joblens-*.rpm
```
The unified RPM will:
1. Install the JobLens Core binary and eBPF objects
2. Create a Python virtual environment at `/usr/lib/joblens/trigger-venv/` for the Trigger
3. Install systemd service files for both `joblens` and `joblens-trigger`
4. Enable and start both services

### Manual Deployment

#### 1. Create systemd Service File
Create `/etc/systemd/system/joblens-trigger.service`:
```ini
[Unit]
Description=JobLens Trigger Service
After=network.target

[Service]
User=<username>
WorkingDirectory=/var/lib/joblens
Environment="JOBLENS_CONFIG_PATH=/etc/JobLens/config.yaml"
ExecStart=/usr/lib/joblens/trigger-venv/bin/python3 -m gunicorn --config /etc/JobLens/trigger/gunicorn.conf.py trigger.app:app
Restart=on-failure
RestartSec=3
StartLimitInterval=0

[Install]
WantedBy=multi-user.target
```

#### 2. Start the Service
```bash
sudo systemctl daemon-reload
sudo systemctl enable joblens-trigger
sudo systemctl start joblens-trigger
```

### Gunicorn Configuration
The unified RPM replaces `/etc/JobLens/trigger/gunicorn.conf.py` on upgrade.
Keep site settings in the two YAML files or systemd environment overrides,
not in the worker startup code.

Gunicorn settings:
- Bind address: `service.host:service.port` from the trigger config, default `127.0.0.1:7592` (`JOBLENS_TRIGGER_BIND` overrides)
- Worker count: 1 (sync by default; gthread with 8 threads when `point_capture.enabled` or `profile_stream.enabled` is true)
- Timeout: 120 seconds
- Log level: info

## Development Notes

### Project Structure
```
trigger/
├── api/               # Flask route definitions and schemas
│   ├── routes.py
│   └── schemas.py
├── core/              # Core business logic
│   ├── config_manager.py
│   ├── etcd_client.py
│   ├── new_config_manager.py
│   ├── rpc_client.py
│   ├── rule_manager.py
│   ├── service_registrar.py
│   └── tools.py
├── utils/             # Utility functions
│   ├── cluster_info.py
│   ├── email_notifier.py
│   └── hardware_info.py
├── app.py             # Flask application entry point
├── app_factory.py     # Application factory
├── entrypoint.py      # Package entry point
├── gunicorn.conf.py   # Gunicorn configuration
├── requirements.txt   # Python dependencies
├── setup.py           # Package setup
├── config.example.yaml # Trigger configuration example
├── joblens-trigger.service  # systemd service unit (included in unified RPM)
├── regustry_api_doc.md      # Registry API documentation
└── README.md          # This document
```

### Core Components

#### ConfigManager
- Supports local YAML config and etcd distributed configuration
- Real-time configuration change monitoring
- Configuration change callback mechanism
- Configuration history

#### RPCClient
- Unix socket-based RPC communication
- Timeout and error handling
- Service health checks
- Function list queries

#### ServiceRegistrar
- Automatic service registration and deregistration
- Registry heartbeat maintenance
- Service instance identity management

### Extending Development

#### Adding a New API Endpoint
Add a new route function in `app.py`:
```python
@app.route('/joblens/new_endpoint', methods=['GET'])
def new_endpoint():
    # Implementation logic
    return jsonify({'status': 'ok'})
```

#### Adding a New Utility Function
Add functions in `tools.py` supporting async or sync operations.

## Troubleshooting

### Common Issues

#### 1. Service Fails to Start
- Check if the JobLens core service is running
- Verify the RPC socket path is correct
- View logs: `sudo journalctl -u joblens-trigger -f`

#### 2. API Requests Return Errors
- Confirm the service port (default 7592) is listening
- Check that request parameter format meets requirements
- Verify RPC connection is working

#### 3. Configuration Updates Not Taking Effect
- Check etcd connection status (if using etcd)
- Confirm config file path permissions
- Verify configuration change callbacks are registered

#### 4. Prometheus Metrics Are Empty
- Confirm there are jobs being monitored
- Check whether RPC calls return data
- Verify metric formatting functions

### Viewing Logs
```bash
# systemd service logs
sudo journalctl -u joblens-trigger -f

# Gunicorn logs (sent to stdout/stderr, captured by journald)
sudo journalctl -u joblens-trigger -f | grep gunicorn
```

## Monitoring & Metrics

### Service Metrics
- `joblens_trigger_requests_total`: Total request count
- `joblens_trigger_request_duration_seconds`: Request duration
- `joblens_trigger_rpc_latency_ms`: RPC call latency

### Integrated Monitoring
The Trigger service itself can be monitored via:
1. **Prometheus**: Scrape the `/metrics` endpoint
2. **Health Checks**: Periodically call `/joblens/healthy`
3. **Log Aggregation**: Collect Gunicorn and systemd logs

## Contributing

Issues and Pull Requests are welcome to improve the Trigger service.

### Development Workflow
1. Fork the project repository
2. Create a feature branch
3. Commit code changes
4. Run basic tests
5. Create a Pull Request

### Code Standards
- Follow PEP 8 coding conventions
- Add necessary documentation comments
- Ensure backward compatibility
- Update relevant documentation

## License

The JobLens Trigger Service follows the overall JobLens project license (Apache-2.0).

## Related Links

- [JobLens Main Project](https://github.com/nowzycc/JobLens)
- [JobLens Documentation](../README.md)
- [API Reference](#api-reference)

---

**JobLens Trigger Service** - Providing powerful HTTP interface and configuration management capabilities for JobLens
