#!/usr/bin/env python3
"""
🔥 NEXUS EMOTE - REAL TCP BRIDGE
Maintains persistent TCP connections to Free Fire servers.
API endpoints use this bridge to actually send packets in real-time.
"""

import asyncio
import json
import os
import re
import ssl
import time
import traceback
import binascii
from datetime import datetime

import aiohttp
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad, unpad

# ===== IMPORTS FROM EXISTING CODEBASE =====
try:
    from Pb2 import MajoRLoGinrEq_pb2, MajoRLoGinrEs_pb2, PorTs_pb2
    from xC4 import (
        CrEaTe_ProTo, GeneRaTePk, Emote_k, EnC_PacKeT, DEc_PacKeT,
        GenJoinSquadsPacket, DecodE_HeX, EnC_AEs, DEc_AEs
    )
    from byte import encrypt_api, decrypt_api
except ImportError as e:
    print(f"⚠️ TCP Bridge import: {e}")
    raise

# ===== CONSTANTS =====
STATIC_KEY = bytes([89, 103, 38, 116, 99, 37, 68, 69, 117, 104, 54, 37, 90, 99, 94, 56])
STATIC_IV = bytes([54, 111, 121, 90, 68, 114, 50, 50, 69, 51, 121, 99, 104, 106, 77, 37])
RECONNECT_DELAY = 3  # seconds between reconnection attempts
KEEPALIVE_INTERVAL = 30  # seconds between keep-alive packets


class TCPBridge:
    """
    Persistent TCP connection manager for Free Fire.
    Maintains Online and Chat connections with auto-reconnect.
    """
    
    def __init__(self):
        # Connection writers
        self.online_writer: asyncio.StreamWriter = None
        self.whisper_writer: asyncio.StreamWriter = None
        self.online_reader: asyncio.StreamReader = None
        self.whisper_reader: asyncio.StreamReader = None
        
        # Auth data
        self.key: bytes = STATIC_KEY
        self.iv: bytes = STATIC_IV
        self.token: str = ""
        self.auth_hex: str = ""  # Pre-built auth token for TCP connections
        self.account_uid: str = ""
        self.region: str = "IND"
        self.online_ip: str = ""
        self.online_port: str = ""
        self.chat_ip: str = ""
        self.chat_port: str = ""
        
        # Connection state
        self.is_connected = False
        self.is_connecting = False
        self.stop_flag = False
        self.online_task: asyncio.Task = None
        self.chat_task: asyncio.Task = None
        self.keepalive_task: asyncio.Task = None
        self.chat_ready = asyncio.Event()
        
        # Callbacks (set by API server)
        self.on_emote_callback = None
        self.on_message_callback = None
        self.on_status_callback = None
        
        print("🔥 TCP Bridge initialized")
    
    async def start(self, uid: str = None, password: str = None, region: str = "IND"):
        """
        Start TCP connection. Reads credentials from MOD_X_FIRE.txt if not provided.
        """
        if self.is_connected or self.is_connecting:
            print("⚠️ Already connecting/connected")
            return True
        
        self.stop_flag = False
        self.region = region.upper()
        
        # Load credentials
        if not uid or not password:
            uid, password = self._load_credentials()
            if not uid or not password:
                print("❌ No credentials provided and MOD_X_FIRE.txt not found")
                return False
        
        # Step 1: OAuth
        print("🔐 Step 1: OAuth...")
        oid, at, err = await self._get_access_token(uid, password)
        if not oid:
            print(f"❌ OAuth failed: {err}")
            return False
        print(f"✅ OAuth success: open_id={oid[:15]}...")
        
        # Step 2: MajorLogin
        print("🔐 Step 2: MajorLogin...")
        login_data = await self._do_major_login(oid, at, region)
        if not login_data:
            print("❌ MajorLogin failed")
            return False
        
        self.token = login_data["token"]
        self.account_uid = login_data["account_uid"]
        self.key = bytes.fromhex(login_data["key"]) if login_data.get("key") else STATIC_KEY
        self.iv = bytes.fromhex(login_data["iv"]) if login_data.get("iv") else STATIC_IV
        url = login_data.get("url", "")
        
        print(f"✅ MajorLogin success: UID={self.account_uid}")
        
        # Step 3: GetLoginData (server IP/Port)
        print("📡 Step 3: GetLoginData...")
        login_data_raw = await self._get_login_data(url, login_data["raw_payload"], self.token)
        if not login_data_raw:
            print("❌ GetLoginData failed")
            return False
        
        # Parse server info
        self.online_ip = login_data_raw.get("online_ip", "")
        self.online_port = login_data_raw.get("online_port", "")
        self.chat_ip = login_data_raw.get("chat_ip", "")
        self.chat_port = login_data_raw.get("chat_port", "")
        
        print(f"📡 Online: {self.online_ip}:{self.online_port}")
        print(f"💬 Chat: {self.chat_ip}:{self.chat_port}")
        
        # Step 4: Build auth token for TCP
        print("🔑 Step 4: Building auth token...")
        self.auth_hex = await self._build_auth_token(
            int(self.account_uid), self.token, 
            int(login_data.get("timestamp", 0)), 
            self.key, self.iv
        )
        print(f"✅ Auth token built: {len(self.auth_hex)} chars")
        
        # Step 5: Start TCP connections
        print("🌐 Step 5: Starting TCP connections...")
        self.is_connecting = True
        self.online_task = asyncio.create_task(self._online_loop())
        self.chat_task = asyncio.create_task(self._chat_loop())
        self.keepalive_task = asyncio.create_task(self._keepalive_loop())
        
        # Wait for connections
        await asyncio.sleep(2)
        
        # Wait for chat ready (timeout 10s)
        try:
            await asyncio.wait_for(self.chat_ready.wait(), timeout=10)
            print("✅ Chat connection ready!")
        except asyncio.TimeoutError:
            print("⚠️ Chat ready timeout, continuing...")
        
        self.is_connected = self.online_writer is not None
        self.is_connecting = False
        print(f"🔥 TCP Bridge {'CONNECTED' if self.is_connected else 'PARTIALLY CONNECTED'}")
        return self.is_connected
    
    async def stop(self):
        """Stop all connections gracefully."""
        print("🛑 Stopping TCP Bridge...")
        self.stop_flag = True
        self.is_connecting = False
        
        # Cancel tasks
        for task in [self.online_task, self.chat_task, self.keepalive_task]:
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        
        # Close writers
        for w in [self.online_writer, self.whisper_writer]:
            if w:
                try:
                    w.close()
                    await w.wait_closed()
                except:
                    pass
        
        self.online_writer = None
        self.whisper_writer = None
        self.is_connected = False
        print("✅ TCP Bridge stopped")
    
    async def send_online(self, packet: bytes) -> bool:
        """Send a packet through the Online TCP connection."""
        if not self.online_writer:
            print("❌ Online writer not available")
            return False
        try:
            self.online_writer.write(packet)
            await self.online_writer.drain()
            return True
        except Exception as e:
            print(f"❌ Send online error: {e}")
            return False
    
    async def send_chat(self, packet: bytes) -> bool:
        """Send a packet through the Chat TCP connection."""
        if not self.whisper_writer:
            print("❌ Chat writer not available")
            return False
        try:
            self.whisper_writer.write(packet)
            await self.whisper_writer.drain()
            return True
        except Exception as e:
            print(f"❌ Send chat error: {e}")
            return False
    
    async def send_emote(self, target_uid: str, emote_id: str) -> bool:
        """Generate and send an emote packet in real-time."""
        try:
            pkt = await Emote_k(int(target_uid), int(emote_id), self.key, self.iv, self.region.lower())
            if not pkt:
                print("❌ Failed to generate emote packet")
                return False
            return await self.send_online(pkt)
        except Exception as e:
            print(f"❌ Send emote error: {e}")
            traceback.print_exc()
            return False
    
    async def send_join_squad(self, team_code: str) -> bool:
        """Generate and send a squad join packet in real-time."""
        try:
            pkt = await GenJoinSquadsPacket(team_code, self.key, self.iv)
            if not pkt:
                print("❌ Failed to generate join squad packet")
                return False
            return await self.send_online(pkt)
        except Exception as e:
            print(f"❌ Send join squad error: {e}")
            traceback.print_exc()
            return False
    
    # ===== INTERNAL: Credentials Loading =====
    
    def _load_credentials(self):
        """Load credentials from MOD_X_FIRE.txt"""
        try:
            with open("MOD_X_FIRE.txt") as f:
                c = f.read()
            um = re.search(r'(?:uid\s*[=:]\s*)(\d+)', c, re.IGNORECASE)
            pm = re.search(r'(?:password\s*[=:]\s*)([^\s\n\r]+)', c, re.IGNORECASE)
            if um and pm:
                print(f"✅ Loaded credentials: UID={um.group(1)}")
                return um.group(1), pm.group(1)
            print("❌ Invalid MOD_X_FIRE.txt format")
            return None, None
        except FileNotFoundError:
            print("❌ MOD_X_FIRE.txt not found")
            return None, None
    
    # ===== INTERNAL: OAuth =====
    
    async def _get_access_token(self, uid: str, password: str):
        """Get guest access token from Garena."""
        url = "https://100067.connect.garena.com/oauth/guest/token/grant"
        headers = {
            "User-Agent": "NEXUS/2.0 (Android 13; SM-S918B)",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        data = {
            "uid": uid, "password": password, "response_type": "token",
            "client_type": "2", "client_id": "100067",
            "client_secret": "2ee44819e9b4598845141067b281621874d0d5d7af9d8f7e00c1e54715b7d1e3",
        }
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, data=data, timeout=15) as resp:
                    if resp.status != 200:
                        return None, None, f"HTTP {resp.status}"
                    js = await resp.json()
                    return js.get("open_id"), js.get("access_token"), None
        except Exception as e:
            return None, None, str(e)
    
    # ===== INTERNAL: MajorLogin =====
    
    async def _do_major_login(self, open_id: str, access_token: str, region: str):
        """Perform MajorLogin and return auth data."""
        try:
            ml = MajoRLoGinrEq_pb2.MajorLogin()
            ml.event_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            ml.game_name = "free fire"
            ml.platform_id = 2
            ml.client_version = "1.126.5"
            ml.open_id = open_id
            ml.access_token = access_token
            ml.language = "en"
            ml.client_ip = ""
            ml.device_type = "Handheld"
            ml.system_software = "Android OS 13 / API-33"
            ml.screen_width = 1080
            ml.screen_height = 2400
            ml.processor_details = "ARMv8"
            ml.memory = 6144
            ml.unique_device_id = f"TCP|{int(time.time())}"
            ml.login_by = 3
            ml.platform_sdk_id = 2
            
            # Encrypt
            raw = ml.SerializeToString()
            key = bytes([89, 103, 38, 116, 99, 37, 68, 69, 117, 104, 54, 37, 90, 99, 94, 56])
            iv = bytes([54, 111, 121, 90, 68, 114, 50, 50, 69, 51, 121, 99, 104, 106, 77, 37])
            cipher = AES.new(key, AES.MODE_CBC, iv)
            encrypted = cipher.encrypt(pad(raw, AES.block_size))
            
            # Send
            url = "https://loginbp.ggpolarbear.com/MajorLogin"
            headers = {
                "User-Agent": "NEXUS-TCP/2.0",
                "Content-Type": "application/x-www-form-urlencoded",
                "ReleaseVersion": "OB55",
            }
            ssl_ctx = ssl.create_default_context()
            ssl_ctx.check_hostname = False
            ssl_ctx.verify_mode = ssl.CERT_NONE
            
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, data=encrypted, ssl=ssl_ctx, timeout=20) as resp:
                    if resp.status != 200:
                        print(f"❌ MajorLogin HTTP {resp.status}")
                        return None
                    resp_data = await resp.read()
            
            # Decrypt
            key2 = bytes([89, 103, 38, 116, 99, 37, 68, 69, 117, 104, 54, 37, 90, 99, 94, 56])
            iv2 = bytes([54, 111, 121, 90, 68, 114, 50, 50, 69, 51, 121, 99, 104, 106, 77, 37])
            cipher2 = AES.new(key2, AES.MODE_CBC, iv2)
            decrypted = unpad(cipher2.decrypt(resp_data), AES.block_size)
            
            # Parse
            lr = MajoRLoGinrEs_pb2.MajorLoginRes()
            lr.ParseFromString(decrypted)
            
            return {
                "success": True,
                "account_uid": str(lr.account_uid),
                "token": lr.token,
                "region": lr.region,
                "url": lr.url,
                "key": binascii.hexlify(lr.key).decode(),
                "iv": binascii.hexlify(lr.iv).decode(),
                "timestamp": lr.timestamp,
                "raw_payload": encrypted,
            }
        except Exception as e:
            print(f"❌ MajorLogin error: {e}")
            traceback.print_exc()
            return None
    
    # ===== INTERNAL: GetLoginData =====
    
    async def _get_login_data(self, base_url: str, payload: bytes, token: str):
        """Get server IP/port info from login data."""
        try:
            url = f"{base_url}/GetLoginData"
            ssl_ctx = ssl.create_default_context()
            ssl_ctx.check_hostname = False
            ssl_ctx.verify_mode = ssl.CERT_NONE
            headers = {
                "User-Agent": "NEXUS-TCP/2.0",
                "Authorization": f"Bearer {token}",
            }
            
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, data=payload, ssl=ssl_ctx, timeout=20) as resp:
                    if resp.status != 200:
                        print(f"❌ GetLoginData HTTP {resp.status}")
                        return None
                    resp_data = await resp.read()
            
            # Parse GetLoginData
            ld = PorTs_pb2.GetLoginData()
            ld.ParseFromString(resp_data)
            
            online_str = ld.Online_IP_Port
            chat_str = ld.AccountIP_Port
            
            result = {}
            if ":" in online_str:
                ip, port = online_str.split(":")
                result["online_ip"] = ip
                result["online_port"] = port
            if ":" in chat_str:
                ip, port = chat_str.split(":")
                result["chat_ip"] = ip
                result["chat_port"] = port
            
            result["account_name"] = ld.AccountName if hasattr(ld, 'AccountName') else ""
            result["clan_id"] = ld.Clan_ID if hasattr(ld, 'Clan_ID') else 0
            
            print(f"✅ Got login data: Online={online_str}, Chat={chat_str}")
            return result
            
        except Exception as e:
            print(f"❌ GetLoginData error: {e}")
            traceback.print_exc()
            return None
    
    # ===== INTERNAL: Build Auth Token =====
    
    async def _build_auth_token(self, target_uid: int, token: str, timestamp: int, key: bytes, iv: bytes) -> str:
        """Build the TCP authentication token hex."""
        uid_hex = hex(target_uid)[2:]
        uid_length = len(uid_hex)
        encrypted_timestamp = await DecodE_HeX(timestamp)
        encrypted_account_token = token.encode().hex()
        encrypted_packet = await EnC_PacKeT(encrypted_account_token, key, iv)
        encrypted_packet_length = hex(len(encrypted_packet) // 2)[2:]
        
        if uid_length == 9: headers = '0000000'
        elif uid_length == 8: headers = '00000000'
        elif uid_length == 10: headers = '000000'
        elif uid_length == 7: headers = '000000000'
        else: headers = '0000000'
        
        return f"0115{headers}{uid_hex}{encrypted_timestamp}00000{encrypted_packet_length}{encrypted_packet}"
    
    # ===== INTERNAL: TCP Online Loop =====
    
    async def _online_loop(self):
        """Maintain persistent Online TCP connection with auto-reconnect."""
        while not self.stop_flag:
            try:
                print(f"🌐 Connecting online: {self.online_ip}:{self.online_port}")
                reader, writer = await asyncio.open_connection(self.online_ip, int(self.online_port))
                self.online_writer = writer
                self.online_reader = reader
                
                # Send auth token
                writer.write(bytes.fromhex(self.auth_hex))
                await writer.drain()
                print("✅ Online connection established, auth sent")
                
                # Reading loop
                while not self.stop_flag:
                    try:
                        data = await asyncio.wait_for(reader.read(9999), timeout=60)
                    except asyncio.TimeoutError:
                        continue
                    
                    if not data:
                        print("⚠️ Online connection closed by server")
                        break
                    
                    data_hex = data.hex()
                    
                    # Handle incoming packets (emote detection, etc.)
                    if data_hex.startswith("0500"):
                        await self._handle_online_packet(data_hex)
                    
                # Cleanup
                if writer:
                    try:
                        writer.close()
                        await writer.wait_closed()
                    except:
                        pass
                self.online_writer = None
                    
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"❌ Online connection error: {e}")
                if not self.stop_flag:
                    print(f"🔄 Reconnecting online in {RECONNECT_DELAY}s...")
                    await asyncio.sleep(RECONNECT_DELAY)
        
        self.online_writer = None
    
    # ===== INTERNAL: TCP Chat Loop =====
    
    async def _chat_loop(self):
        """Maintain persistent Chat TCP connection with auto-reconnect."""
        while not self.stop_flag:
            try:
                print(f"💬 Connecting chat: {self.chat_ip}:{self.chat_port}")
                reader, writer = await asyncio.open_connection(self.chat_ip, int(self.chat_port))
                self.whisper_writer = writer
                self.whisper_reader = reader
                
                # Send auth token
                writer.write(bytes.fromhex(self.auth_hex))
                await writer.drain()
                self.chat_ready.set()
                print("✅ Chat connection established, auth sent")
                
                # Reading loop
                while not self.stop_flag:
                    try:
                        data = await asyncio.wait_for(reader.read(9999), timeout=60)
                    except asyncio.TimeoutError:
                        continue
                    
                    if not data:
                        print("⚠️ Chat connection closed by server")
                        break
                    
                    data_hex = data.hex()
                    
                    # Handle chat packets
                    if data_hex.startswith("120000"):
                        await self._handle_chat_packet(data_hex)
                
                # Cleanup
                if writer:
                    try:
                        writer.close()
                        await writer.wait_closed()
                    except:
                        pass
                self.whisper_writer = None
                    
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"❌ Chat connection error: {e}")
                if not self.stop_flag:
                    print(f"🔄 Reconnecting chat in {RECONNECT_DELAY}s...")
                    await asyncio.sleep(RECONNECT_DELAY)
        
        self.whisper_writer = None
    
    # ===== INTERNAL: Keep-Alive =====
    
    async def _keepalive_loop(self):
        """Send keep-alive packets periodically."""
        while not self.stop_flag:
            try:
                if self.online_writer:
                    # Build keep-alive packet
                    fields = {1: 99, 2: {1: int(time.time()), 2: 1}}
                    pkt_type = '0514' if self.region == "IND" else '0519' if self.region == "BD" else '0515'
                    try:
                        pkt = await GeneRaTePk(
                            (await CrEaTe_ProTo(fields)).hex(), pkt_type, self.key, self.iv
                        )
                        if pkt:
                            await self.send_online(pkt)
                    except:
                        pass
            except:
                pass
            await asyncio.sleep(KEEPALIVE_INTERVAL)
    
    # ===== INTERNAL: Packet Handlers =====
    
    async def _handle_online_packet(self, data_hex: str):
        """Process incoming online packets."""
        try:
            from xC4 import DeCode_PackEt
            decoded = await DeCode_PackEt(data_hex[10:])
            if decoded:
                packet_json = json.loads(decoded)
                
                # Emote detection
                if self.on_emote_callback:
                    try:
                        sender_uid = packet_json.get('5', {}).get('data', {}).get('1', {}).get('data')
                        emote_id = packet_json.get('5', {}).get('data', {}).get('2', {}).get('data')
                        if sender_uid and emote_id:
                            await self.on_emote_callback(str(sender_uid), str(emote_id), packet_json)
                    except:
                        pass
                
                # Squad data
                if self.on_status_callback:
                    try:
                        await self.on_status_callback(packet_json)
                    except:
                        pass
        except:
            pass
    
    async def _handle_chat_packet(self, data_hex: str):
        """Process incoming chat packets."""
        try:
            from xC4 import DeCode_PackEt
            decoded = await DeCode_PackEt(data_hex[10:])
            if decoded:
                packet_json = json.loads(decoded)
                
                if self.on_message_callback:
                    try:
                        await self.on_message_callback(packet_json)
                    except:
                        pass
        except:
            pass
    
    # ===== STATUS =====
    
    def get_status(self) -> dict:
        """Get current connection status."""
        return {
            "connected": self.is_connected,
            "connecting": self.is_connecting,
            "online_writer": self.online_writer is not None,
            "chat_writer": self.whisper_writer is not None,
            "account_uid": self.account_uid,
            "region": self.region,
            "online_server": f"{self.online_ip}:{self.online_port}",
            "chat_server": f"{self.chat_ip}:{self.chat_port}",
        }


# ===== GLOBAL INSTANCE =====
tcp_bridge = TCPBridge()
