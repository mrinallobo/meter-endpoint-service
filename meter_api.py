from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field, field_validator
from typing import Literal
from kafkaa import KafkaManager
from dotenv import load_dotenv
import uvicorn
import asyncio
import json
import random
import time
import os

app = FastAPI(title="Meter Alarm API", description="API for receiving meter alarm data")
load_dotenv(override=True)
METER_TOPIC= "meter_data"
VALID_METER_TARGETS = ['electricity', 'coal', 'gas', 'water']

kafka_manager = KafkaManager(bootstrap_servers="localhost:29092")

# WebSocket simulation settings
class SimulationSettings:
    def __init__(self):
        self.frequency = 10.0  # seconds between emissions
        self.high_range = (1800, 3000)  # high values range
        self.low_range = (10, 30)   # low values range
        self.is_high_phase = True   # start with high values
        self.meter_targets = VALID_METER_TARGETS
        
simulation_settings = SimulationSettings()  
class AlarmRequest(BaseModel):
    meter_target: str = Field(..., description="Type of alarm (electricity, coal, gas, water)")
    meter_name: str = Field(..., description="Name of the meter")
    value: int = Field(..., ge=0, description="Non-negative integer value")

    @field_validator('meter_target')
    def validate_meter_target(cls, v):
        if not v:
            raise ValueError('meter_target is required')

        v = v.lower().strip()
        if v not in VALID_METER_TARGETS:
            raise ValueError(f'Invalid meter_target. Must be one of: {", ".join(VALID_METER_TARGETS)}')

        return v

class AlarmResponse(BaseModel):
    message: str
    meter_name: str
    meter_target: str
    value: int
    status: str

class SimulationConfigRequest(BaseModel):
    frequency: float = Field(default=2.0, ge=0.1, le=60.0, description="Frequency in seconds between emissions")
    high_min: int = Field(default=80, ge=0, description="Minimum value for high phase")
    high_max: int = Field(default=100, ge=0, description="Maximum value for high phase")
    low_min: int = Field(default=10, ge=0, description="Minimum value for low phase")
    low_max: int = Field(default=30, ge=0, description="Maximum value for low phase")

    @field_validator('high_max')
    def validate_high_range(cls, v, values):
        if 'high_min' in values.data and v <= values.data['high_min']:
            raise ValueError('high_max must be greater than high_min')
        return v

    @field_validator('low_max')
    def validate_low_range(cls, v, values):
        if 'low_min' in values.data and v <= values.data['low_min']:
            raise ValueError('low_max must be greater than low_min')
        return v

@app.post("/alarm", response_model=AlarmResponse)
async def receive_alarm(alarm_data: AlarmRequest):
    """
    - **meter_target**: Must be one of: electricity, coal, gas, water (case insensitive)
    - **meter_name**: Name of the meter
    - **value**: Must be a non-negative integer
    """
    kafka_manager.send_meter_message(
        topic=METER_TOPIC,
        name=alarm_data.meter_name,
        meter_value=alarm_data.value,
        meter_target=alarm_data.meter_target
    )

    return AlarmResponse(
        message="Alarm received and forwarded successfully",
        meter_name=alarm_data.meter_name,
        meter_target=alarm_data.meter_target,
        value=alarm_data.value,
        status="processed"
    )

@app.post("/simulation/config")
async def update_simulation_config(config: SimulationConfigRequest):
    """Update the simulation configuration for frequency and value ranges."""
    simulation_settings.frequency = config.frequency
    simulation_settings.high_range = (config.high_min, config.high_max)
    simulation_settings.low_range = (config.low_min, config.low_max)
    
    return {
        "message": "Simulation configuration updated successfully",
        "frequency": config.frequency,
        "high_range": simulation_settings.high_range,
        "low_range": simulation_settings.low_range
    }

@app.get("/simulation/config")
async def get_simulation_config():
    """Get the current simulation configuration."""
    return {
        "frequency": simulation_settings.frequency,
        "high_range": simulation_settings.high_range,
        "low_range": simulation_settings.low_range,
        "current_phase": "high" if simulation_settings.is_high_phase else "low"
    }

def generate_meter_data():
    """Generate meter data with rhythmic high/low pattern."""
    # Alternate between high and low phases
    if simulation_settings.is_high_phase:
        value = random.randint(*simulation_settings.high_range)
    else:
        value = random.randint(*simulation_settings.low_range)
    
    # Toggle phase for next iteration
    simulation_settings.is_high_phase = not simulation_settings.is_high_phase
    
    # Select random meter target
    meter_target = random.choice(simulation_settings.meter_targets)
    
    # Generate random facility and meter numbers (1-10) - same number for both
    facility_meter_num = random.randint(1, 10)
    meter_name = f"facility{facility_meter_num}_meter{facility_meter_num}"
    
    return {
        "meter_name": meter_name,
        "meter_target": meter_target,
        "value": value,
        "timestamp": time.time(),
        "phase": "high" if not simulation_settings.is_high_phase else "low"  # Show current phase
    }

@app.websocket("/ws/meter")
async def websocket_meter_endpoint(websocket: WebSocket):
    """WebSocket endpoint that emits rhythmic meter data and sends to Kafka."""
    await websocket.accept()
    
    try:
        while True:
            # Generate meter data
            meter_data = generate_meter_data()
            
            # Send to Kafka
            kafka_manager.send_meter_message(
                topic=METER_TOPIC,
                name=meter_data["meter_name"],
                meter_value=meter_data["value"],
                meter_target=meter_data["meter_target"]
            )
            
            # Send to WebSocket client
            await websocket.send_text(json.dumps(meter_data))
            
            # Wait for the configured frequency
            await asyncio.sleep(simulation_settings.frequency)
            
    except WebSocketDisconnect:
        print("WebSocket client disconnected")
    except Exception as e:
        print(f"WebSocket error: {e}")
        await websocket.close()

@app.get("/")
async def serve_client():
    """Serve the WebSocket client HTML page."""
    return FileResponse("websocket_client.html")


if __name__ == "__main__":
    uvicorn.run("meter_api:app", host="0.0.0.0", port=8000, reload=True)