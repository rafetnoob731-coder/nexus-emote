#!/usr/bin/env python3
"""
🔥 NEXUS EMOTE API v2.1 - REAL TCP INTEGRATION
Emote management + Real-time packet sending via persistent TCP connections.
"""

import asyncio
import json
import os
import re
import time
import traceback
from datetime import datetime
from typing import Optional, List, Dict
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, Query, Path, Body, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

# ===== IMPORTS FROM EXISTING CODEBASE =====
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad, unpad

from Pb2 import MajoRLoGinrEq_pb2, MajoRLoGinrEs_pb2
from xC4 import Emote_k, GenJoinSquadsPacket, CrEaTe_ProTo, GeneRaTePk, EnC_PacKeT
from byte import encrypt_api

# ===== TCP BRIDGE =====
from tcp_bridge import tcp_bridge

# ===== CONSTANTS =====
API_VERSION = "2.1.0"
API_START_TIME = time.time()

STATIC_KEY = bytes([89, 103, 38, 116, 99, 37, 68, 69, 117, 104, 54, 37, 90, 99, 94, 56])
STATIC_IV = bytes([54, 111, 121, 90, 68, 114, 50, 50, 69, 51, 121, 99, 104, 106, 77, 37])

# ===================== EMOTE DATABASE =====================
EMOTE_DB_NUMBERS = {}  # '1' -> '909000001'
EMOTE_DB_NAMES = {}    # 'ak' -> '909000063'
EMOTE_DB = {}          # combined

EMOTE_CATEGORIES = {
    "dance":       {"name": "Dance Emotes", "range": (909000001, 909000009)},
    "expression":  {"name": "Expression Emotes", "range": (909000010, 909000029)},
    "action":      {"name": "Action Emotes", "range": (909000030, 909000049)},
    "interaction": {"name": "Interaction Emotes", "range": (909000050, 909000079)},
    "special":     {"name": "Special Emotes", "range": (909000080, 909000099)},
    "seasonal":    {"name": "Seasonal Emotes", "range": (909000100, 909000199)},
    "bundle":      {"name": "Bundle Emotes", "range": (909000200, 909000299)},
    "ranked":      {"name": "Ranked Emotes", "range": (909000300, 909000399)},
    "victory":     {"name": "Victory Emotes", "range": (909000400, 909000499)},
    "limited":     {"name": "Limited Emotes", "range": (909000500, 909000999)},
    "event":       {"name": "Event Emotes", "range": (909001000, 909010000)},
    "exclusive":   {"name": "Exclusive Emotes", "range": (909035000, 909052999)},
}

def load_emote_database():
    global EMOTE_DB_NUMBERS, EMOTE_DB_NAMES, EMOTE_DB
    try:
        if os.path.exists("emotes.json"):
            with open("emotes.json") as f:
                raw = json.load(f)
            es = raw.get("EMOTES", {})
            if "numbers" in es: EMOTE_DB_NUMBERS = es["numbers"]
            if "names" in es: EMOTE_DB_NAMES = es["names"]
            EMOTE_DB = {}
            EMOTE_DB.update(EMOTE_DB_NUMBERS)
            EMOTE_DB.update(EMOTE_DB_NAMES)
            print(f"✅ Loaded {len(EMOTE_DB_NUMBERS)} numeric + {len(EMOTE_DB_NAMES)} named = {len(EMOTE_DB)} total emotes")
        else:
            EMOTE_DB = {"1": "909000001"}
            print("⚠️ emotes.json not found, using fallback")
    except Exception as e:
        print(f"❌ Error loading emotes: {e}")
        EMOTE_DB = {}

load_emote_database()

# Update category counts
for cat, info in EMOTE_CATEGORIES.items():
    lo, hi = info["range"]
    info["count"] = 0
    for eid in EMOTE_DB.values():
        try:
            if lo <= int(eid) <= hi:
                info["count"] += 1
        except:
            pass

# ===== EMOTE LOOKUP HELPERS =====
def get_emote_name(emote_id: str) -> str:
    for key, eid in EMOTE_DB_NUMBERS.items():
        if str(eid) == str(emote_id):
            return f"#{key} (ID: {eid})"
    for name, eid in EMOTE_DB_NAMES.items():
        if str(eid) == str(emote_id):
            return f"{name} (ID: {eid})"
    if emote_id in EMOTE_DB_NUMBERS:
        return f"#{emote_id} (ID: {EMOTE_DB_NUMBERS[emote_id]})"
    if emote_id in EMOTE_DB_NAMES:
        return f"{emote_id} (ID: {EMOTE_DB_NAMES[emote_id]})"
    return f"Unknown ({emote_id})"

def lookup_emote(emote_id: str) -> Optional[dict]:
    for key, eid in EMOTE_DB_NUMBERS.items():
        if str(eid) == str(emote_id):
            return {"id": str(eid), "key": key, "source": "numeric", "name": get_emote_name(str(eid))}
    for name, eid in EMOTE_DB_NAMES.items():
        if str(eid) == str(emote_id):
            return {"id": str(eid), "key": name, "source": "named", "name": get_emote_name(str(eid))}
    if emote_id in EMOTE_DB_NUMBERS:
        eid = EMOTE_DB_NUMBERS[emote_id]
        return {"id": str(eid), "key": emote_id, "source": "numeric", "name": get_emote_name(str(eid))}
    if emote_id in EMOTE_DB_NAMES:
        eid = EMOTE_DB_NAMES[emote_id]
        return {"id": str(eid), "key": emote_id, "source": "named", "name": get_emote_name(str(eid))}
    return None

def search_emotes(query: str) -> List[Dict]:
    results = []
    q = query.lower()
    seen = set()
    for key, eid in EMOTE_DB_NUMBERS.items():
        if q in key.lower() or q in str(eid).lower():
            if eid not in seen:
                seen.add(eid)
                results.append({"id": str(eid), "key": key, "source": "numeric", "name": get_emote_name(str(eid))})
    for name, eid in EMOTE_DB_NAMES.items():
        if q in name.lower() or q in str(eid).lower():
            if eid not in seen:
                seen.add(eid)
                results.append({"id": str(eid), "key": name, "source": "named", "name": get_emote_name(str(eid))})
    return results

# ===== PYDANTIC MODELS =====
class JoinRequest(BaseModel):
    tc: str = Field(..., description="Team code")
    uid1: str = Field(..., description="Primary target UID")
    uid2: Optional[str] = Field(None)
    uid3: Optional[str] = Field(None)
    uid4: Optional[str] = Field(None)
    uid5: Optional[str] = Field(None)
    uid6: Optional[str] = Field(None)
    emote_id: Optional[str] = Field("909000001", description="Emote ID to send")
    region: Optional[str] = Field("IND", description="Region")

class EmoteSendRequest(BaseModel):
    target_uid: str = Field(..., description="Target player UID")
    emote_id: str = Field(..., description="Emote ID")
    count: Optional[int] = Field(1, description="Times to send (max 50)")
    region: Optional[str] = Field("IND")

class BridgeStartRequest(BaseModel):
    uid: Optional[str] = Field(None, description="Bot UID (omit to use MOD_X_FIRE.txt)")
    password: Optional[str] = Field(None, description="Bot password")
    region: Optional[str] = Field("IND", description="Game region")

# ===== LIFESPAN =====
@asynccontextmanager
async def lifespan(app: FastAPI):
    print(f"🚀 NEXUS EMOTE API v{API_VERSION}")
    print(f"📊 Emotes: {len(EMOTE_DB)}")
    print(f"🔌 TCP Bridge ready. POST /api/bridge/start to connect.")
    yield
    print("🛑 Shutting down...")
    if tcp_bridge.is_connected:
        await tcp_bridge.stop()

# ===== FASTAPI APP =====
app = FastAPI(title="🔥 NEXUS EMOTE API", version=API_VERSION, lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

# ===================== ROOT =====================
@app.get("/")
async def root():
    bridge = tcp_bridge.get_status()
    return {
        "service": "🔥 NEXUS EMOTE API",
        "version": API_VERSION,
        "status": "online",
        "emotes_loaded": len(EMOTE_DB),
        "tcp_bridge": bridge,
        "endpoints": {
            "GET /": "This page",
            "GET /health": "Health check",
            "GET /api/emotes": "List all emotes",
            "GET /api/emotes/search?q=": "Search emotes",
            "GET /api/emotes/{id}": "Get emote by ID/key",
            "GET /api/emotes/category/{cat}": "Emotes by category",
            "POST /api/bridge/start": "Start TCP connection",
            "POST /api/bridge/stop": "Stop TCP connection",
            "GET  /api/bridge/status": "TCP bridge status",
            "POST /api/public/join": "🔥 REAL: Join squad + send emote via TCP",
            "POST /api/public/emote": "🎭 REAL: Send emote via TCP",
        },
    }

@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "emotes": len(EMOTE_DB),
        "tcp_connected": tcp_bridge.is_connected,
        "uptime_seconds": int(time.time() - API_START_TIME),
    }

# ===================== EMOTE DATABASE API =====================
@app.get("/api/emotes")
async def list_emotes(
    page: int = Query(1, ge=1),
    limit: int = Query(50, ge=1, le=500),
    source: str = Query("all", pattern="^(all|numeric|named)$"),
):
    all_emotes = []
    if source in ("all", "numeric"):
        for k, v in EMOTE_DB_NUMBERS.items():
            all_emotes.append({"id": str(v), "key": k, "source": "numeric", "name": get_emote_name(str(v))})
    if source in ("all", "named"):
        for k, v in EMOTE_DB_NAMES.items():
            all_emotes.append({"id": str(v), "key": k, "source": "named", "name": get_emote_name(str(v))})
    try:
        all_emotes.sort(key=lambda x: int(x["id"]))
    except:
        pass
    total = len(all_emotes)
    start = (page - 1) * limit
    items = all_emotes[start:start + limit]
    return {
        "total": total,
        "numeric_count": len(EMOTE_DB_NUMBERS),
        "named_count": len(EMOTE_DB_NAMES),
        "page": page,
        "limit": limit,
        "total_pages": (total + limit - 1) // limit,
        "emotes": items,
    }

@app.get("/api/emotes/search")
async def search_emotes_api(q: str = Query(..., min_length=1)):
    results = search_emotes(q)
    return {"query": q, "total": len(results), "results": results}

@app.get("/api/emotes/{emote_id}")
async def get_emote(emote_id: str = Path(..., description="Emote ID or key")):
    result = lookup_emote(emote_id)
    if result:
        result["found"] = True
        return result
    return {"id": emote_id, "found": False, "message": "Not found. Use /api/emotes to list all."}

@app.get("/api/emotes/category/{category}")
async def emotes_by_category(category: str = Path(...)):
    cat = EMOTE_CATEGORIES.get(category.lower())
    if not cat:
        return {
            "category": category, "total": 0,
            "error": f"Unknown. Available: {', '.join(EMOTE_CATEGORIES.keys())}",
            "available_categories": [{"key": k, "name": v["name"]} for k, v in EMOTE_CATEGORIES.items()],
        }
    lo, hi = cat["range"]
    results = []
    seen = set()
    for k, v in EMOTE_DB_NUMBERS.items():
        try:
            ei = int(v)
            if lo <= ei <= hi and v not in seen:
                seen.add(v)
                results.append({"id": str(v), "key": k, "name": get_emote_name(str(v))})
        except:
            pass
    for k, v in EMOTE_DB_NAMES.items():
        try:
            ei = int(v)
            if lo <= ei <= hi and v not in seen:
                seen.add(v)
                results.append({"id": str(v), "key": k, "name": get_emote_name(str(v))})
        except:
            pass
    return {
        "category": category, "category_name": cat["name"],
        "total": len(results), "count_in_db": cat["count"],
        "emotes": sorted(results, key=lambda x: int(x["id"])),
    }

# ===================== TCP BRIDGE CONTROL =====================
@app.post("/api/bridge/start")
async def bridge_start(req: BridgeStartRequest = Body(None)):
    """
    Start the TCP bridge connection to Free Fire servers.
    Uses MOD_X_FIRE.txt credentials if uid/password not provided.
    """
    start = time.time()
    try:
        success = await tcp_bridge.start(
            uid=req.uid if req else None,
            password=req.password if req else None,
            region=req.region if req and req.region else "IND",
        )
        status = tcp_bridge.get_status()
        return {
            "success": success,
            "message": "TCP bridge connected!" if success else "Connection failed",
            "status": status,
            "duration_ms": int((time.time() - start) * 1000),
        }
    except Exception as e:
        return JSONResponse({
            "success": False, "error": str(e),
            "duration_ms": int((time.time() - start) * 1000),
        }, status_code=500)

@app.post("/api/bridge/stop")
async def bridge_stop():
    """Stop the TCP bridge connection."""
    start = time.time()
    try:
        await tcp_bridge.stop()
        return {
            "success": True,
            "message": "TCP bridge stopped",
            "duration_ms": int((time.time() - start) * 1000),
        }
    except Exception as e:
        return JSONResponse({
            "success": False, "error": str(e),
        }, status_code=500)

@app.get("/api/bridge/status")
async def bridge_status():
    """Get TCP bridge connection status."""
    return tcp_bridge.get_status()

# ===================== EMOTE SENDING (REAL TCP) =====================
@app.post("/api/public/join")
async def join_and_emote(req: JoinRequest):
    """
    🔥 REAL: Join squad via TCP + invite UIDs + send emote.
    
    Requires active TCP bridge connection.
    Start bridge first: POST /api/bridge/start
    """
    start = time.time()
    result = {
        "success": False, "operation": "join_emote", "team_code": req.tc,
        "targets": [], "emote_id": req.emote_id,
        "emote_name": get_emote_name(req.emote_id), "region": req.region,
        "steps": [], "errors": [], "duration_ms": 0,
    }
    targets = [getattr(req, f"uid{i}") for i in range(1, 7) if getattr(req, f"uid{i}")]
    result["targets"] = targets
    
    try:
        # Check bridge
        if not tcp_bridge.is_connected or not tcp_bridge.online_writer:
            result["errors"].append("TCP bridge not connected. POST /api/bridge/start first.")
            result["steps"].append({"step": 0, "name": "TCP Bridge", "status": "❌"})
            result["duration_ms"] = int((time.time() - start) * 1000)
            return JSONResponse(result, 400)
        
        result["steps"].append({"step": 1, "name": "TCP Bridge", "status": "✅"})
        
        # Step 2: Join squad via TCP
        join_pkt = await GenJoinSquadsPacket(req.tc, tcp_bridge.key, tcp_bridge.iv)
        if join_pkt:
            sent = await tcp_bridge.send_online(join_pkt)
            result["steps"].append({
                "step": 2, "name": f"Join squad (TC: {req.tc})",
                "status": "✅" if sent else "❌",
                "packet_size": len(join_pkt),
                "tcp_sent_real": sent,
            })
        else:
            result["steps"].append({"step": 2, "name": f"Join squad (TC: {req.tc})", "status": "❌"})
        
        await asyncio.sleep(0.3)
        
        # Step 3: Invite targets
        invites = []
        for t in targets:
            try:
                fields = {1: 2, 2: {1: int(t), 2: req.region, 4: 6}}
                pkt_type = '0514' if req.region.lower() == "ind" else '0519' if req.region.lower() == "bd" else '0515'
                pkt = await GeneRaTePk((await CrEaTe_ProTo(fields)).hex(), pkt_type, tcp_bridge.key, tcp_bridge.iv)
                if pkt:
                    sent = await tcp_bridge.send_online(pkt)
                    invites.append({"uid": t, "status": "✅" if sent else "❌", "tcp_sent_real": sent})
                else:
                    invites.append({"uid": t, "status": "❌"})
            except Exception as e:
                invites.append({"uid": t, "status": "❌", "error": str(e)})
            await asyncio.sleep(0.1)
        result["steps"].append({"step": 3, "name": "Invite targets", "invites": invites})
        
        # Step 4: Send emote via TCP
        emotes_sent = []
        for t in targets:
            try:
                emote_pkt = await Emote_k(int(t), int(req.emote_id), tcp_bridge.key, tcp_bridge.iv, req.region.lower())
                if emote_pkt:
                    sent = await tcp_bridge.send_online(emote_pkt)
                    emotes_sent.append({
                        "uid": t, "emote_id": req.emote_id,
                        "emote_name": get_emote_name(req.emote_id),
                        "status": "✅" if sent else "❌", "tcp_sent_real": sent,
                        "packet_size": len(emote_pkt),
                    })
                else:
                    emotes_sent.append({"uid": t, "status": "❌", "error": "Packet generation failed"})
            except Exception as e:
                emotes_sent.append({"uid": t, "status": "❌", "error": str(e)})
            await asyncio.sleep(0.1)
        result["steps"].append({"step": 4, "name": f"Send emote ({get_emote_name(req.emote_id)})", "emotes": emotes_sent})
        
        result["success"] = True
        result["summary"] = {
            "targets": len(targets),
            "invites_sent": sum(1 for i in invites if i.get("status") == "✅"),
            "emotes_sent": sum(1 for e in emotes_sent if e.get("status") == "✅"),
            "all_tcp_real": True,
        }
        
    except Exception as e:
        result["errors"].append(str(e))
        traceback.print_exc()
    
    result["duration_ms"] = int((time.time() - start) * 1000)
    return JSONResponse(result, 200 if result["success"] else 500)

@app.post("/api/public/emote")
async def send_emote(req: EmoteSendRequest):
    """
    🎭 REAL: Send emote to a player via active TCP connection.
    
    Requires active TCP bridge connection.
    Start bridge first: POST /api/bridge/start
    """
    start = time.time()
    result = {
        "success": False, "operation": "send_emote",
        "target_uid": req.target_uid, "emote_id": req.emote_id,
        "emote_name": get_emote_name(req.emote_id),
        "count": min(req.count, 50), "region": req.region,
    }
    
    try:
        if not tcp_bridge.is_connected or not tcp_bridge.online_writer:
            result["error"] = "TCP bridge not connected. POST /api/bridge/start first."
            return JSONResponse(result, 400)
        
        packets_sent = 0
        packets_failed = 0
        details = []
        
        for i in range(min(req.count, 50)):
            try:
                emote_pkt = await Emote_k(int(req.target_uid), int(req.emote_id), tcp_bridge.key, tcp_bridge.iv, req.region.lower())
                if emote_pkt:
                    sent = await tcp_bridge.send_online(emote_pkt)
                    if sent:
                        packets_sent += 1
                        details.append({"seq": i + 1, "status": "✅"})
                    else:
                        packets_failed += 1
                        details.append({"seq": i + 1, "status": "❌"})
                else:
                    packets_failed += 1
                    details.append({"seq": i + 1, "status": "❌", "error": "Packet gen failed"})
            except Exception as e:
                packets_failed += 1
                details.append({"seq": i + 1, "status": "❌", "error": str(e)})
            await asyncio.sleep(0.05)
        
        result["success"] = packets_sent > 0
        result["packets_sent"] = packets_sent
        result["packets_failed"] = packets_failed
        result["total"] = packets_sent + packets_failed
        result["details"] = details[:20]
        result["tcp_real"] = True
        
    except Exception as e:
        result["error"] = str(e)
        traceback.print_exc()
    
    result["duration_ms"] = int((time.time() - start) * 1000)
    return JSONResponse(result)

# ===================== MAIN =====================
if __name__ == '__main__':
    port = int(os.environ.get("PORT", 8000))
    host = os.environ.get("HOST", "0.0.0.0")
    print(f"""
╔══════════════════════════════════════════╗
║    🔥 NEXUS EMOTE API v{API_VERSION}         ║
║    Real TCP Emote System                  ║
╠══════════════════════════════════════════╣
║  📡 http://{host}:{port}                     ║
║  📖 http://{host}:{port}/docs                ║
║  📊 Emotes: {len(EMOTE_DB)}                    ║
║  🌐 Start TCP: POST /api/bridge/start      ║
╚══════════════════════════════════════════╝
    """)
    uvicorn.run("api_server:app", host=host, port=port, log_level="info")
