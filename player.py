"""播放器核心模块：Router、Recorder、State，辅助 RingBuffer、HeartbeatController"""

import json
import logging
import threading
import time
from pathlib import Path
import queue
import requests
from collections import deque
from threading import Thread
from ftfy import fix_text
from urllib.parse import unquote, urlparse

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s', force=True)
logger = logging.getLogger(__name__)

AUDIO_EXTS = {'.mp3', '.wav', '.m4a', '.flac', '.ogg', '.aac', '.wma'}

class RingBuffer:
    """环形缓冲区：存储最近N条原始数据，防内存爆炸"""

    def __init__(self, max_size=100, max_item_size=2048):
        self.buffer = deque(maxlen=max_size)
        self.max_item_size = max_item_size
        self.lock = threading.Lock()
        self._total_bytes = 0

    def push(self, data):
        with self.lock:
            json_str = json.dumps(data, ensure_ascii=False, default=str)
            if len(json_str) > self.max_item_size:
                truncated = json_str[:self.max_item_size]
                data = {"_truncated": True, "_partial": truncated}
                json_str = json.dumps(data)
            item = {
                "timestamp": time.time(),
                "size": len(json_str),
                "data": data
            }
            if len(self.buffer) >= self.buffer.maxlen:
                oldest = self.buffer[0]
                self._total_bytes -= oldest.get("size", 0)
            self.buffer.append(item)
            self._total_bytes += item["size"]
            if self._total_bytes > self.max_item_size * self.buffer.maxlen * 2:
                logger.warning(f"环形缓冲区异常: {self._total_bytes} bytes，强制清理")
                self._force_cleanup()

    def _force_cleanup(self):
        keep_count = len(self.buffer) // 2
        if keep_count > 0:
            new_buffer = deque(list(self.buffer)[-keep_count:], maxlen=self.buffer.maxlen)
            self.buffer = new_buffer
            self._total_bytes = sum(item.get("size", 0) for item in self.buffer)

    def get_all(self):
        with self.lock:
            return list(self.buffer)

    def get_last(self, n=10):
        with self.lock:
            return list(self.buffer)[-n:]

    def clear(self):
        with self.lock:
            self.buffer.clear()
            self._total_bytes = 0

    def get_stats(self):
        with self.lock:
            return {
                "count": len(self.buffer),
                "max_size": self.buffer.maxlen,
                "total_bytes": self._total_bytes,
                "avg_item_size": self._total_bytes // max(len(self.buffer), 1)
            }

class HeartbeatController:
    """心跳控制器：动态调整轮询频率"""

    def __init__(self, idle_interval=5.0, active_interval=1.0):
        self.idle_interval = idle_interval
        self.active_interval = active_interval
        self._current_interval = idle_interval
        self._lock = threading.Lock()
        self._active = False
        self._last_active_time = 0

    def set_active(self):
        with self._lock:
            self._current_interval = self.active_interval
            self._active = True
            self._last_active_time = time.time()

    def set_idle(self):
        with self._lock:
            self._current_interval = self.idle_interval
            self._active = False

    def get_interval(self):
        with self._lock:
            if self._active and time.time() - self._last_active_time > 10:
                self._active = False
                self._current_interval = self.idle_interval
            return self._current_interval

    def is_active(self):
        with self._lock:
            return self._active

class StateVoter:
    """状态投票器：滑动窗口，投票决定状态，返回最新数据"""

    def __init__(self, window_size=5):
        self.window_size = window_size
        self._states = deque(maxlen=window_size)
        self._datas = deque(maxlen=window_size)

    def reset(self):
        self._states.clear()
        self._datas.clear()

    def vote(self, status, data=None):
        self._states.append(status)
        if data:
            self._datas.append(data)
        if len(self._states) < self.window_size:
            return None
        counts = {}
        for s in self._states:
            counts[s] = counts.get(s, 0) + 1
        max_status = max(counts, key=counts.get)
        max_count = counts[max_status]
        if max_count < (self.window_size // 2 + 1):
            return None
        latest_data = self._datas[-1] if self._datas else {}
        return (max_status, latest_data)

class LinkPlayController:
    """LinkPlay 设备控制器"""

    def __init__(self, config):
        self.ip = config.get("linkplay_ip", "")
        self.port = config.get("linkplay_port", 80)
        self.base_url = f"http://{self.ip}:{self.port}"
        self._volume = config.get("volume", 70)

        self.session = requests.Session()
        self.session.headers.update({"User-Agent": "LinkPlayManager-Monitor/1.0"})
        self._monitor_lock = threading.Lock()
        self.last_monitor_time = 0

        self._manual_session = requests.Session()
        self._manual_session.headers.update({"User-Agent": "LinkPlayManager-Manual/1.0"})

        logger.info(f"LinkPlayController 初始化: IP={self.ip}, Port={self.port}")

    def _monitor_request(self, url, timeout=8):
        with self._monitor_lock:
            try:
                resp = self.session.get(url, timeout=timeout)
                self.last_monitor_time = time.time()
                return resp
            except Exception as e:
                self.last_monitor_time = time.time()
                raise e

    def _manual_request(self, url, timeout=10):
        try:
            return self._manual_session.get(url, timeout=timeout)
        except Exception as e:
            logger.error(f"手动请求失败: {e}")
            raise e

    def update_config(self, ip=None, port=None, volume=None):
        updated = False
        if ip is not None:
            self.ip = ip
            self.base_url = f"http://{self.ip}:{self.port}"
            updated = True
        if port is not None:
            self.port = port
            self.base_url = f"http://{self.ip}:{self.port}"
            updated = True
        if volume is not None:
            self._volume = max(0, min(100, volume))
            updated = True
        if updated:
            self.session = requests.Session()
            self.session.headers.update({"User-Agent": "LinkPlayManager-Monitor/1.0"})
            self._manual_session = requests.Session()
            self._manual_session.headers.update({"User-Agent": "LinkPlayManager-Manual/1.0"})
        return updated

    def is_online(self):
        if not self.ip:
            return False
        try:
            resp = self._monitor_request(f"{self.base_url}/httpapi.asp?command=getStatusEx", timeout=5)
            return resp.status_code == 200
        except Exception:
            return False

    def play_url(self, audio_url, duration_minutes=0, is_manual=False):
        requester = self._manual_request if is_manual else self._monitor_request
        try:
            cmd = f"{self.base_url}/httpapi.asp?command=setPlayerCmd:play:{audio_url}"
            resp = requester(cmd, timeout=10)
            if resp.status_code == 200:
                if duration_minutes > 0 and is_manual:
                    Thread(target=lambda: (time.sleep(duration_minutes * 60), self.stop(is_manual=True)), daemon=True).start()
                return True, "播放成功"
            return False, f"HTTP {resp.status_code}"
        except Exception as e:
            return False, str(e)

    def stop(self, is_manual=False):
        requester = self._manual_request if is_manual else self._monitor_request
        try:
            requester(f"{self.base_url}/httpapi.asp?command=setPlayerCmd:stop")
            return True
        except Exception:
            return False

    def pause(self, is_manual=False):
        requester = self._manual_request if is_manual else self._monitor_request
        try:
            resp = requester(f"{self.base_url}/httpapi.asp?command=setPlayerCmd:stop")
            return resp.status_code == 200
        except Exception:
            return False

    def seek_to(self, target_seconds, is_manual=False):
        requester = self._manual_request if is_manual else self._monitor_request
        try:
            cmd = f"{self.base_url}/httpapi.asp?command=setPlayerCmd:seek:{target_seconds}"
            resp = requester(cmd)
            return resp.status_code == 200
        except Exception:
            return False

    def set_volume(self, volume, is_manual=False):
        if not 0 <= volume <= 100:
            return False, "音量范围 0-100"
        requester = self._manual_request if is_manual else self._monitor_request
        try:
            cmd = f"{self.base_url}/httpapi.asp?command=setPlayerCmd:vol:{volume}"
            resp = requester(cmd)
            if resp.status_code == 200:
                self._volume = volume
                return True, f"音量已设置为 {volume}"
            return False, f"HTTP {resp.status_code}"
        except Exception as e:
            return False, str(e)

    @property
    def volume(self):
        return self._volume

    def _get_raw_status(self):
        try:
            resp = self._monitor_request(f"{self.base_url}/httpapi.asp?command=getPlayerStatus")
            if resp.status_code == 200:
                return resp.text
        except Exception:
            pass
        return None

    def get_playback_status(self):
        status_text = self._get_raw_status()
        if not status_text:
            return {
                "status": "", "url": "", "position_ms": 0, "duration_ms": 0,
                "volume": self._volume, "mode": "", "loop": "", "mute": "",
                "_raw": None, "_error": "no_response"
            }
        try:
            data = json.loads(status_text)
            lower = {k.lower(): v for k, v in data.items()}
            raw_url = lower.get("title", "")
            url = fix_text(raw_url) if isinstance(raw_url, str) else (str(raw_url) if raw_url else "")
            return {
                "status": lower.get("status", ""),
                "url": url,
                "position_ms": int(lower.get("curpos", 0)),
                "duration_ms": int(lower.get("totlen", 0)),
                "volume": int(lower.get("vol", self._volume)),
                "mode": lower.get("mode", ""),
                "loop": lower.get("loop", ""),
                "mute": lower.get("mute", ""),
                "_raw": status_text[:500],
                "_error": None
            }
        except Exception as e:
            return {
                "status": "", "url": "", "position_ms": 0, "duration_ms": 0,
                "volume": self._volume, "mode": "", "loop": "", "mute": "",
                "_raw": status_text[:500], "_error": str(e)
            }

    def get_device_info(self):
        try:
            resp = self._monitor_request(f"{self.base_url}/httpapi.asp?command=getStatusEx")
            if resp.status_code == 200:
                data = json.loads(resp.text)
                return {
                    "model": data.get("hardware", ""),
                    "firmware": data.get("firmware", ""),
                    "mac": data.get("MAC", ""),
                    "name": data.get("DeviceName", "")
                }
        except Exception:
            pass
        return {"model": "", "firmware": "", "mac": "", "name": ""}

    def resume_from(self, url, position_seconds, max_retries=3):
        try:
            cmd = f"{self.base_url}/httpapi.asp?command=setPlayerCmd:play:{url}"
            resp = self._manual_request(cmd, timeout=10)
            if resp.status_code != 200:
                return False, f"播放命令失败: HTTP {resp.status_code}", 0
        except Exception as e:
            return False, f"播放异常: {str(e)}", 0

        if position_seconds <= 0:
            return True, "已从头开始播放", 0

        play_started = False
        for _ in range(20):
            time.sleep(0.5)
            try:
                status_text = self._get_raw_status()
                if status_text:
                    data = json.loads(status_text)
                    lower = {k.lower(): v for k, v in data.items()}
                    if lower.get("status") == "play":
                        play_started = True
                        break
            except Exception:
                pass

        if not play_started:
            logger.warning("设备未确认进入播放状态，继续尝试 seek")

        time.sleep(1)
        actual_position = 0
        seek_success = False

        for _ in range(max_retries):
            try:
                self._manual_request(f"{self.base_url}/httpapi.asp?command=setPlayerCmd:seek:{position_seconds}")
            except Exception:
                pass
            time.sleep(1.5)
            try:
                status_text = self._get_raw_status()
                if status_text:
                    data = json.loads(status_text)
                    lower = {k.lower(): v for k, v in data.items()}
                    actual_position = int(lower.get("curpos", 0)) // 1000
                    if abs(actual_position - position_seconds) <= 3:
                        seek_success = True
                        break
            except Exception:
                pass

        if seek_success:
            return True, f"恢复播放成功（从 {position_seconds // 60}:{position_seconds % 60:02d} 继续）", actual_position
        return True, "已开始播放（位置校正失败，从头播放）", 0

class PlayerRecorder:
    """记录员：纯 JSON 读写"""

    def __init__(self, progress_path):
        self.progress_path = Path(progress_path)
        self.lock = threading.Lock()
        self.write_timeout = 2
        self.read_timeout = 2

    def _load(self):
        deadline = time.time() + self.read_timeout
        while time.time() < deadline:
            try:
                if not self.progress_path.exists():
                    return {}
                with open(self.progress_path, 'r', encoding='utf-8') as f:
                    return json.load(f)
            except json.JSONDecodeError:
                return {}
            except (PermissionError, OSError):
                time.sleep(0.1)
        return {}

    def _save(self, data):
        deadline = time.time() + self.write_timeout
        while time.time() < deadline:
            try:
                tmp_path = self.progress_path.with_suffix(".tmp")
                with open(tmp_path, 'w', encoding='utf-8') as f:
                    json.dump(data, f, ensure_ascii=False, indent=2)
                tmp_path.replace(self.progress_path)
                return True
            except (PermissionError, OSError):
                time.sleep(0.1)
        try:
            with open(self.progress_path, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            return True
        except Exception:
            return False

    def get(self, folder_key):
        return self._load().get(folder_key)

    def set(self, folder_key, url, position_ms, duration_ms=0):
        with self.lock:
            data = self._load()
            data[folder_key] = {
                "url": url,
                "position_ms": position_ms,
                "duration_ms": duration_ms,
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
            }
            return self._save(data)

    def delete(self, folder_key):
        with self.lock:
            data = self._load()
            if folder_key in data:
                del data[folder_key]
                return self._save(data)
            return True

    def clean(self):
        with self.lock:
            return self._save({})

    def get_all_keys(self):
        return list(self._load().keys())

    def get_all(self):
        return self._load()

class PlayerRouter:
    """
    统一路由器：
      - 本地: /media/local/<path>，兼容旧 /audio/<path>
      - MinIO: /media/minio/<name>/<object>
    source_lister(source, folder) 由 app.py 注入，返回：
      [{'name','obj_path','url'}...] 或 [str...]
    """

    def __init__(self, audio_base_path, local_ip, local_port,
                 source_lister=None, folder_key_func=None):
        self.audio_base = Path(audio_base_path).resolve()
        self.local_ip = local_ip
        self.local_port = local_port
        self.base_url = f"http://{local_ip}:{local_port}/media/local/"
        self.source_lister = source_lister
        self.folder_key_func = folder_key_func

    def _strip_host(self, url):
        u = unquote(url or '').split('?', 1)[0]
        if u.startswith('http://') or u.startswith('https://'):
            parsed = urlparse(u)
            return parsed.path
        return u

    def parse_url(self, url):
        """返回 (source, folder, filename)"""
        path = self._strip_host(url)
        if not path:
            return None, None, None

        if path.startswith('/audio/'):
            rel = path[len('/audio/'):]
            p = Path(rel)
            folder = p.parent.as_posix() if p.parent.as_posix() != '.' else ''
            return 'local', folder, p.name

        if path.startswith('/media/local/'):
            rel = path[len('/media/local/'):]
            p = Path(rel)
            folder = p.parent.as_posix() if p.parent.as_posix() != '.' else ''
            return 'local', folder, p.name

        if path.startswith('/media/minio/'):
            rest = path[len('/media/minio/'):]
            if '/' not in rest:
                return f'minio:{rest}', '', ''
            name, obj = rest.split('/', 1)
            parts = obj.split('/')
            return f'minio:{name}', '/'.join(parts[:-1]), parts[-1]

        if path.startswith('/minio/'):
            rest = path[len('/minio/'):]
            if '/' not in rest:
                return f'minio:{rest}', '', ''
            name, obj = rest.split('/', 1)
            parts = obj.split('/')
            return f'minio:{name}', '/'.join(parts[:-1]), parts[-1]

        return None, None, None

    def url_to_local(self, url):
        source, folder, filename = self.parse_url(url)
        if source != 'local' or not filename:
            return None
        rel = (Path(folder) / filename) if folder else Path(filename)
        local_path = (self.audio_base / rel).resolve()
        if not str(local_path).startswith(str(self.audio_base)):
            return None
        return local_path

    def local_to_url(self, local_path):
        try:
            local_path = Path(local_path).resolve()
            relative = local_path.relative_to(self.audio_base).as_posix()
            return f"{self.base_url}{relative}"
        except ValueError:
            return None

    def get_folder_key(self, url):
        source, folder, _ = self.parse_url(url)
        if not source:
            return None
        if source == 'local':
            target = (self.audio_base / folder).resolve() if folder else self.audio_base
            return str(target)
        if self.folder_key_func:
            return self.folder_key_func(source, folder)
        return f"{source}:{(folder or '').strip('/')}"

    def get_parent_folder(self, url):
        source, folder, _ = self.parse_url(url)
        return folder if source else None

    def is_root(self, url):
        source, folder, _ = self.parse_url(url)
        return source is not None and not folder

    def file_exists(self, url):
        source, folder, filename = self.parse_url(url)
        if source is None or not filename:
            return False
        if source == 'local':
            local_path = self.url_to_local(url)
            return local_path is not None and local_path.exists()
        return True

    def list_folder_items(self, folder="", source="local"):
        folder = (folder or '').strip().strip('/')
        if source == 'local':
            base = self.audio_base / folder if folder else self.audio_base
            if not base.exists() or not base.is_dir():
                return []
            result = []
            for f in sorted(base.iterdir()):
                if f.is_file() and f.suffix.lower() in AUDIO_EXTS:
                    rel = (Path(folder) / f.name).as_posix() if folder else f.name
                    result.append({
                        'name': f.name,
                        'obj_path': rel,
                        'url': f"{self.base_url}{rel}"
                    })
            return result

        if not self.source_lister:
            logger.warning("source_lister 未注入，无法列远程文件")
            return []
        try:
            items = self.source_lister(source, folder)
            result = []
            for it in items:
                if isinstance(it, dict):
                    url = it.get('url', '')
                    if url and not url.startswith('http'):
                        url = f"http://{self.local_ip}:{self.local_port}{url}"
                    result.append({
                        'name': it.get('name') or it.get('obj_path', '').split('/')[-1],
                        'obj_path': it.get('obj_path', ''),
                        'url': url
                    })
                else:
                    result.append({'name': str(it), 'obj_path': str(it), 'url': ''})
            return result
        except Exception as e:
            logger.error(f"远程 list_folder_items 异常: {e}")
            return []

    def list_files(self, folder="", source="local"):
        return [it['name'] for it in self.list_folder_items(folder, source) if it.get('name')]

    def get_url(self, folder, filename, source="local"):
        if source == 'local':
            local_path = self.audio_base / folder / filename if folder else self.audio_base / filename
            return self.local_to_url(local_path)
        for it in self.list_folder_items(folder, source):
            if it['name'] == filename:
                return it['url']
        return None

    def get_sibling_urls(self, url):
        source, folder, _ = self.parse_url(url)
        if not source:
            return []
        return [it['url'] for it in self.list_folder_items(folder, source) if it.get('url')]

    def get_prev_next(self, url):
        siblings = self.get_sibling_urls(url)
        if not siblings:
            return {"prev": None, "next": None}
        norm = lambda u: fix_text(unquote(u or '')).rstrip('/')
        target = norm(url)
        idx = None
        for i, s in enumerate(siblings):
            if norm(s) == target:
                idx = i
                break
        if idx is None:
            return {"prev": None, "next": None}
        return {
            "prev": siblings[idx - 1] if idx > 0 else None,
            "next": siblings[idx + 1] if idx + 1 < len(siblings) else None
        }

    def list_folders(self):
        if not self.audio_base.exists():
            return []
        return sorted([f.name for f in self.audio_base.iterdir() if f.is_dir()])

class PlayerState:
    """状态机：单例，监控驱动，异步处理"""
    _instance = None

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self, controller=None, router=None, recorder=None):
        if hasattr(self, '_initialized') and self._initialized:
            return
        self._initialized = True

        self.controller = controller
        self.router = router
        self.recorder = recorder

        self._disconnect_time = 0
        self._offline_timeout = 30

        self.state = "stopped"
        self.current_url = ""
        self.current_position_ms = 0
        self.total_duration_ms = 0
        self._state_lock = threading.Lock()
        self.online = False
        self.volume = 0

        self._state_voter = StateVoter(window_size=5)
        self._online_voter = StateVoter(window_size=3)

        self.ring_buffer = RingBuffer(max_size=100)
        self.heartbeat = HeartbeatController(idle_interval=5.0, active_interval=1.0)
        self.event_queue = queue.Queue(maxsize=200)

        self._monitor_running = False
        self._monitor_thread = None
        self._event_thread = None

        self._nav_cache = {}
        self._nav_cache_time = 0

        self._checkpoint_queue = queue.Queue(maxsize=50)
        self._checkpoint_thread = None

        logger.info("PlayerState 初始化完成")

    def start(self):
        if self._monitor_running:
            return
        self._monitor_running = True
        self._monitor_thread = Thread(target=self._monitor_loop, daemon=True, name="Monitor")
        self._monitor_thread.start()
        self._event_thread = Thread(target=self._event_loop, daemon=True, name="EventProcessor")
        self._event_thread.start()
        self._checkpoint_thread = Thread(target=self._checkpoint_loop, daemon=True, name="CheckpointSaver")
        self._checkpoint_thread.start()
        logger.info("PlayerState 后台线程已启动")

    def shutdown(self):
        self._monitor_running = False
        if self._monitor_thread:
            self._monitor_thread.join(timeout=3)
        if self._event_thread:
            self._event_thread.join(timeout=3)
        if self._checkpoint_thread:
            self._checkpoint_thread.join(timeout=3)
        logger.info("PlayerState 后台线程已停止")

    # ==================== 监控线程 ====================

    def _monitor_loop(self):
        logger.info("监控线程启动")
        while self._monitor_running:
            interval = self.heartbeat.get_interval()
            next_run = time.time() + interval
            try:
                if not self.controller:
                    time.sleep(5)
                    continue
                device_status = self.controller.get_playback_status()
                online = device_status.get("_error") is None
                self.event_queue.put({
                    "type": "device_status",
                    "online": online,
                    "device_status": device_status,
                    "timestamp": time.time()
                })
            except Exception as e:
                logger.error(f"监控线程异常: {e}", exc_info=True)
                self.event_queue.put({
                    "type": "device_status",
                    "online": None,
                    "device_status": {"_error": str(e)},
                    "timestamp": time.time()
                })
            sleep_time = next_run - time.time()
            if sleep_time > 0:
                time.sleep(sleep_time)

    # ==================== 事件处理线程 ====================

    def _event_loop(self):
        logger.info("事件处理线程启动")
        while self._monitor_running:
            try:
                event = self.event_queue.get(timeout=1)
                self._process_event(event)
            except queue.Empty:
                continue
            except Exception as e:
                logger.error(f"事件处理异常: {e}", exc_info=True)

    def _process_event(self, event):
        if event.get("type") == "device_status":
            self._handle_device_status(event)
        elif event.get("type") == "user_action":
            self._handle_user_action(event)

    def _is_valid_data(self, device_status):
        if device_status.get("_error"):
            return False
        status = device_status.get("status", "")
        if not status:
            return False
        url = device_status.get("url", "")
        if not url:
            return False
        position = device_status.get("position_ms", 0)
        duration = device_status.get("duration_ms", 0)
        if status == "play" and position == 0 and duration == 0:
            return False
        return True

    def _handle_device_status(self, event):
        self.online = event.get("online")
        device_status = event.get("device_status", {})
        if self.online is None:
            return
        if not self._is_valid_data(device_status):
            return
        device_state = device_status.get("status", "")
        state_map = {"play": "playing", "pause": "paused", "stop": "stopped"}
        mapped_state = state_map.get(device_state)
        if not mapped_state:
            return
        with self._state_lock:
            decided_online = self._online_voter.vote(self.online)
            if decided_online is None:
                return
            if not decided_online:
                if self.state in ("playing", "paused"):
                    self.state = "disconnected"
                    self._disconnect_time = time.time()
                elif self.state == "disconnected":
                    if time.time() - self._disconnect_time > self._offline_timeout:
                        logger.warning("设备长时间离线，标记播放中断")
                        self.state = "interrupted"
                        self._queue_checkpoint()
                return
            else:
                if self.state == "disconnected":
                    self.state = "playing"
                    self._disconnect_time = 0
            result = self._state_voter.vote(mapped_state, device_status)
            if result is None:
                return
            decided_state, last_data = result
            self.state = decided_state
            self.current_position_ms = last_data.get("position_ms", 0)
            self.total_duration_ms = last_data.get("duration_ms", 0)
            self.current_url = last_data.get("url", "")
            self.volume = last_data.get("volume", 0)
            self._queue_checkpoint()

    def _handle_user_action(self, event):
        if event.get("action") in ("play", "pause", "stop"):
            self.heartbeat.set_active()

    def _auto_next(self, next_url):
        try:
            time.sleep(1)
            if not self.controller:
                return
            self.controller.play_url(next_url, is_manual=False)
        except Exception as e:
            logger.error(f"自动下一首异常: {e}", exc_info=True)

    # ==================== 断点保存线程 ====================

    def _checkpoint_loop(self):
        logger.info("断点保存线程启动")
        while self._monitor_running:
            try:
                task = self._checkpoint_queue.get(timeout=1)
                if task and self.recorder:
                    self.recorder.set(
                        task["folder_key"],
                        task["url"],
                        task["position_ms"],
                        task.get("duration_ms", 0)
                    )
            except queue.Empty:
                continue
            except Exception as e:
                logger.error(f"断点保存异常: {e}")

    def _queue_checkpoint(self):
        """断点保存：统一用 router.get_folder_key(url)，本地兼容绝对路径，远程用 minio:<name>:<folder>"""
        if not self.current_url or self.current_position_ms <= 0:
            return
        if not self.router:
            return
        folder_key = self.router.get_folder_key(self.current_url)
        if not folder_key:
            return
        try:
            self._checkpoint_queue.put({
                "folder_key": folder_key,
                "url": self.current_url,
                "position_ms": self.current_position_ms,
                "duration_ms": self.total_duration_ms
            }, timeout=0.5)
        except queue.Full:
            logger.warning("断点保存队列已满，丢弃本次保存")

    # ==================== 对外接口 ====================

    def get_status(self):
        with self._state_lock:
            nav = self._get_nav_cached(self.current_url) if self.current_url else {}
            return {
                "state": self.state,
                "url": self.current_url,
                "position_ms": self.current_position_ms,
                "duration_ms": self.total_duration_ms,
                "nav": nav,
                "online": self.online,
                "device_status": self.state,
                "volume": self.volume,
                "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
            }

    def get_debug_info(self):
        return {
            "current_state": self.state,
            "heartbeat_interval": self.heartbeat.get_interval(),
            "event_queue_size": self.event_queue.qsize(),
            "checkpoint_queue_size": self._checkpoint_queue.qsize(),
            "ring_buffer": self.ring_buffer.get_stats(),
            "recent_events": self.ring_buffer.get_last(10)
        }

    def _play_url_internal(self, url, is_manual=False):
        with self._state_lock:
            self._state_voter.reset()
            self._online_voter.reset()
            if self.state == "playing" and self.current_position_ms > 0:
                self._queue_checkpoint()
            if self.state in ("playing", "paused"):
                if self.controller:
                    self.controller.stop(is_manual=is_manual)
                time.sleep(0.5)
            if not self.router or not self.router.file_exists(url):
                return False, "文件不存在"
            if not self.controller:
                return False, "控制器未初始化"
            success, msg = self.controller.play_url(url, is_manual=is_manual)
            if not success:
                return False, msg
            dummy_data = {"position_ms": 0, "duration_ms": 0, "url": url}
            for _ in range(self._state_voter.window_size):
                self._state_voter.vote("playing", dummy_data)
            for _ in range(self._online_voter.window_size):
                self._online_voter.vote(True)
            self.current_url = url
            self.current_position_ms = 0
            self.total_duration_ms = 0
            self.state = "playing"
            if is_manual:
                self.heartbeat.set_active()
            return True, "播放成功"

    def play(self, folder, filename, is_manual=False, source="local"):
        url = self.router.get_url(folder, filename, source=source) if self.router else None
        if not url:
            return False, "无法生成 URL"
        return self._play_url_internal(url, is_manual=is_manual)

    def play_url(self, url, is_manual=False):
        return self._play_url_internal(url, is_manual=is_manual)

    def stop(self, is_manual=False):
        with self._state_lock:
            if self.state not in ("playing", "paused"):
                return False, "没有在播放"
            if self.current_position_ms > 0:
                self._queue_checkpoint()
            if self.controller:
                self.controller.stop(is_manual=is_manual)
            self.state = "stopped"
            if is_manual:
                self.heartbeat.set_active()
            else:
                self.heartbeat.set_idle()
            return True, "已停止"

    def pause(self, is_manual=False):
        if not self.controller:
            return False, "控制器未初始化"
        success = self.controller.pause(is_manual=is_manual)
        if success:
            if is_manual:
                self.heartbeat.set_active()
            return True, "已发送暂停/恢复命令"
        return False, "暂停/恢复失败"

    def next_track(self, is_manual=False):
        with self._state_lock:
            if not self.current_url:
                return False, "没有当前播放记录"
            nav = self._get_nav_cached(self.current_url)
            if not nav.get("next"):
                return False, "已经是最后一首"
            return self._play_url_internal_no_lock(nav["next"], is_manual=is_manual)

    def prev_track(self, is_manual=False):
        with self._state_lock:
            if not self.current_url:
                return False, "没有当前播放记录"
            nav = self._get_nav_cached(self.current_url)
            if not nav.get("prev"):
                return False, "已经是第一首"
            return self._play_url_internal_no_lock(nav["prev"], is_manual=is_manual)

    def _play_url_internal_no_lock(self, url, is_manual=False):
        if self.state == "playing" and self.current_position_ms > 0:
            self._queue_checkpoint()
        if self.state in ("playing", "paused"):
            if self.controller:
                self.controller.stop(is_manual=is_manual)
            time.sleep(0.5)
        if not self.router or not self.router.file_exists(url):
            return False, "文件不存在"
        if not self.controller:
            return False, "控制器未初始化"
        success, msg = self.controller.play_url(url, is_manual=is_manual)
        if not success:
            return False, msg
        self.current_url = url
        self.current_position_ms = 0
        self.total_duration_ms = 0
        self.state = "playing"
        if is_manual:
            self.heartbeat.set_active()
        return True, "播放成功"

    def resume(self, folder, source="local"):
        """统一从 source + folder 恢复；本地/远程均支持断点"""
        with self._state_lock:
            folder = (folder or '').strip().strip('/')
            items = self.router.list_folder_items(folder, source) if self.router else []
            if not items:
                logger.error(f"[resume] source={source} folder={folder} 没有音频文件")
                return False, f"文件夹 {folder} 没有音频文件"

            # 目标 folder_key
            if source == 'local':
                target_key = str((self.router.audio_base / folder).resolve()) if folder else str(self.router.audio_base)
            else:
                target_key = self.router.folder_key_func(source, folder) if self.router.folder_key_func else f"{source}:{folder}"

            # 当前是否就在目标文件夹
            cur_source, cur_folder, _ = self.router.parse_url(self.current_url) if self.current_url else (None, None, None)
            cur_key = None
            if self.current_url:
                cur_key = self.router.get_folder_key(self.current_url)

            url = None
            position_ms = 0
            duration_ms = 0

            if cur_key == target_key and self.current_url:
                url = self.current_url
                position_ms = self.current_position_ms
                duration_ms = self.total_duration_ms
                logger.info(f"[resume] 当前就在目标文件夹, 使用当前状态: {url} pos={position_ms}")
            else:
                checkpoint = self.recorder.get(target_key) if self.recorder else None
                if checkpoint:
                    url = checkpoint.get("url", "")
                    position_ms = checkpoint.get("position_ms", 0)
                    duration_ms = checkpoint.get("duration_ms", 0)
                    logger.info(f"[resume] 读取目标断点 key={target_key} url={url} pos={position_ms}")
                else:
                    logger.info(f"[resume] 目标无断点, 播第一个: {items[0]['name']}")
                    return self._play_first_item(items, is_manual=True)

            # 断点 url 可能已不存在（文件删除/改名），回退第一个
            if not url:
                return self._play_first_item(items, is_manual=True)

            if duration_ms > 0 and position_ms >= duration_ms - 5000:
                logger.info("[resume] 上次文件已播完, 播下一个")
                return self._play_next_in_folder(items, url, is_manual=True)

            if self.state in ("playing", "paused"):
                if self.current_position_ms > 0:
                    self._queue_checkpoint()
                if self.controller:
                    self.controller.stop(is_manual=True)
                time.sleep(0.5)

            if not self.router.file_exists(url):
                return self._play_first_item(items, is_manual=True)

            success, msg = self.controller.play_url(url, is_manual=True)
            if not success:
                return False, f"播放失败: {msg}"

            started = False
            for _ in range(20):
                time.sleep(0.5)
                status = self.controller.get_playback_status()
                if status.get("status") == "play":
                    started = True
                    break

            if started and position_ms > 0:
                self.controller.seek_to(position_ms // 1000, is_manual=True)

            self.current_url = url
            self.current_position_ms = position_ms
            self.total_duration_ms = duration_ms
            self.state = "playing"
            self.heartbeat.set_active()
            return True, f"从断点恢复（{position_ms // 1000}秒处）"

    def _play_first_item(self, items, is_manual=True):
        if not items:
            return False, "文件夹为空"
        return self._play_url_internal_no_lock(items[0]['url'], is_manual=is_manual)

    def _play_next_in_folder(self, items, current_url, is_manual=True):
        try:
            norm = lambda u: fix_text(unquote(u or '')).rstrip('/')
            target = norm(current_url)
            idx = None
            for i, it in enumerate(items):
                if norm(it.get('url', '')) == target:
                    idx = i
                    break
            if idx is not None and idx + 1 < len(items):
                return self._play_url_internal_no_lock(items[idx + 1]['url'], is_manual=is_manual)
            return self._play_first_item(items, is_manual=is_manual)
        except Exception as e:
            logger.error(f"[resume] 播放下一个异常: {e}")
            return False, f"播放下一个异常: {e}"

    def _urls_match(self, url1, url2):
        if not url1 or not url2:
            return False
        u1 = fix_text(unquote(url1)).rstrip('/')
        u2 = fix_text(unquote(url2)).rstrip('/')
        return u1 == u2

    def _get_nav_cached(self, url):
        now = time.time()
        cache_key = self._nav_cache.get("url")
        if url == cache_key and now - self._nav_cache_time < 10:
            return self._nav_cache
        nav = self.router.get_prev_next(url) if self.router else {"prev": None, "next": None}
        self._nav_cache = {"url": url, **nav}
        self._nav_cache_time = now
        return self._nav_cache



