#!/usr/bin/env python3
"""
🔥 NEXUS EMOTE - PythonAnywhere Always-On Task
Runs the TCP bridge 24/7 for real emote sending.
Communicates with the web API via a command queue file.
"""
import asyncio
import json
import os
import sys
import time
import traceback

# Add project to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from tcp_bridge import tcp_bridge

COMMAND_FILE = "/home/rafetnoob731/nexus-emote/commands.json"
RESULT_FILE = "/home/rafetnoob731/nexus-emote/results.json"

async def process_commands():
    """Read and execute commands from the queue file."""
    if not os.path.exists(COMMAND_FILE):
        return
    
    try:
        with open(COMMAND_FILE, "r") as f:
            commands = json.load(f)
        
        if not commands:
            return
        
        # Process each command
        results = []
        for cmd in commands:
            cmd_type = cmd.get("type")
            cmd_id = cmd.get("id")
            try:
                if cmd_type == "emote":
                    target_uid = cmd.get("target_uid")
                    emote_id = cmd.get("emote_id")
                    success = await tcp_bridge.send_emote(target_uid, emote_id)
                    results.append({"id": cmd_id, "type": "emote", "success": success})
                
                elif cmd_type == "join":
                    tc = cmd.get("tc")
                    success = await tcp_bridge.send_join_squad(tc)
                    results.append({"id": cmd_id, "type": "join", "success": success})
                
                elif cmd_type == "start":
                    uid = cmd.get("uid")
                    password = cmd.get("password")
                    region = cmd.get("region", "IND")
                    success = await tcp_bridge.start(uid, password, region)
                    results.append({"id": cmd_id, "type": "start", "success": success})
                
                elif cmd_type == "stop":
                    await tcp_bridge.stop()
                    results.append({"id": cmd_id, "type": "stop", "success": True})
            except Exception as e:
                results.append({"id": cmd_id, "type": cmd_type, "success": False, "error": str(e)})
        
        # Write results
        with open(RESULT_FILE, "w") as f:
            json.dump({"results": results, "timestamp": time.time()}, f)
        
        # Clear commands
        with open(COMMAND_FILE, "w") as f:
            json.dump([], f)
            
    except Exception as e:
        print(f"Command processing error: {e}")

async def main():
    print("=" * 50)
    print("🔥 NEXUS EMOTE - PythonAnywhere TCP Bot")
    print("=" * 50)
    print("Starting...")
    
    # Start TCP bridge with stored credentials
    try:
        success = await tcp_bridge.start(region="IND")
        if success:
            print("✅ TCP Bridge connected!")
        else:
            print("⚠️ TCP Bridge not connected (waiting for commands)")
    except Exception as e:
        print(f"⚠️ Start error: {e}")
    
    # Main loop: check for commands every 5 seconds
    print("🔄 Watching for commands...")
    while True:
        try:
            await process_commands()
        except Exception as e:
            print(f"❌ Loop error: {e}")
        
        await asyncio.sleep(5)

if __name__ == "__main__":
    asyncio.run(main())
