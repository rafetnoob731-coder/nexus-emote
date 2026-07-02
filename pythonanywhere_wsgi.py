"""
PythonAnywhere WSGI entry point for 🔥 NEXUS EMOTE API
"""
import sys, os

# Add project directory to path
path = os.path.dirname(os.path.abspath(__file__))
if path not in sys.path:
    sys.path.insert(0, path)

# Activate virtual environment
venv_path = os.path.join(path, 'venv', 'lib', 'python3.10', 'site-packages')
if os.path.exists(venv_path) and venv_path not in sys.path:
    sys.path.insert(0, venv_path)

# Import the FastAPI app
from api_server import app

# Vercel/WSGI compatibility wrapper
async def application(scope, receive, send):
    if scope['type'] == 'http':
        await app(scope, receive, send)
    elif scope['type'] == 'lifespan':
        while True:
            message = await receive()
            if message['type'] == 'lifespan.startup':
                await send({'type': 'lifespan.startup.complete'})
            elif message['type'] == 'lifespan.shutdown':
                await send({'type': 'lifespan.shutdown.complete'})
                return
