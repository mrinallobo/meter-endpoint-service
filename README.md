# Meter Endpoint Service

A FastAPI-based service that provides REST and WebSocket endpoints for meter alarm data with Kafka integration.


### Prerequisites

- Python 3.8+
- Kafka server running on `localhost:29092`
- Required Python packages (see Installation)

### Installation

1. Clone the repository:
```bash
git clone <repository-url>
cd meter-endpoint-service
```

2. Create a virtual environment:
```bash
python -m venv .venv
.venv\Scripts\activate  # Windows
# or
source .venv/bin/activate  # Linux/Mac
```

3. Install dependencies:
```bash
pip install fastapi uvicorn kafka-python python-dotenv websockets
```



### Running the Service

Start the server:
```bash
python meter_api.py
```

The service will be available at:
- **API Documentation**: http://localhost:8000/docs
- **WebSocket Client**: http://localhost:8000/
- **WebSocket Endpoint**: ws://localhost:8000/ws/meter

