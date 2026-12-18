import threading
import time
import heapq
import re
import logging
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from urllib.parse import unquote

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s', force=True)
logger = logging.getLogger(__name__)


# ============================================================
# Cron 解析（纯 Python，不依赖外部库）
# ============================================================

def _parse_field(field, low, high):
    values = set()
    for part in field.split(","):
        part = part.strip()
        if not part:
            continue
        if part == "*":
            values.update(range(low, high + 1))
        elif "/" in part:
            try:
                base, step = part.split("/")
                step = int(step)
                if step <= 0:
                    continue
                if base == "*":
                    values.update(range(low, high + 1, step))
                elif "-" in base:
                    start, end = map(int, base.split("-"))
                    values.update(range(max(start, low), min(end, high) + 1, step))
                else:
                    values.update(range(int(base), high + 1, step))
            except (ValueError, IndexError):
                continue
        elif "-" in part:
            try:
                start, end = map(int, part.split("-"))
                values.update(range(max(start, low), min(end, high) + 1))
            except ValueError:
                continue
        else:
            try:
                val = int(part)
                if low <= val <= high:
                    values.add(val)
            except ValueError:
                continue
    return sorted(values)


def parse_cron(cron_expr):
    if not cron_expr or not isinstance(cron_expr, str):
        raise ValueError("cron 表达式不能为空")
    cron_expr = cron_expr.replace("?", "*")
    fields = cron_expr.strip().split()
    if len(fields) != 5:
        raise ValueError(f"cron 表达式需要5段, 当前 {len(fields)} 段: {cron_expr}")

    ranges = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 6)]
    results = []
    for i, field in enumerate(fields):
        low, high = ranges[i]
        parsed = _parse_field(field, low, high)
        if not parsed:
            raise ValueError(f"cron 第 {i+1} 段解析结果为空: {field}")
        results.append(parsed)
    return tuple(results)


def get_next_cron_time(cron_expr, now=None):
    if now is None:
        now = datetime.now()
    try:
        minutes, hours, days, months, weekdays = parse_cron(cron_expr)
    except Exception as e:
        logger.error(f"cron 解析失败: {cron_expr} - {e}")
        return None

    current = now.replace(second=0, microsecond=0)
    max_steps = 366 * 24 * 60

    for _ in range(max_steps):
        current += timedelta(minutes=1)
        if current.month not in months:
            continue
        if current.day not in days:
            continue
        cron_weekday = (current.weekday() + 1) % 7
        if cron_weekday not in weekdays:
            continue
        if current.hour not in hours:
            continue
        if current.minute not in minutes:
            continue
        return current

    logger.warning(f"cron 在一年内未找到匹配时间: {cron_expr}")
    return None


# ============================================================
# TaskScheduler
# ============================================================

class TaskScheduler:
    """定时任务调度器（单例）"""

    _instance = None
    _lock = threading.Lock()

    PLAY_TIMEOUT = 10
    RECOVER_MAX = 3
    CHECK_INTERVAL = 5
    WAIT_DELAY = 10

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            with cls._lock:
                if cls._instance is None:
                    cls._instance = super().__new__(cls)
                    cls._instance._initialized = False
        return cls._instance

    def __init__(self, player_state=None, task_recorder=None):
        if self._initialized:
            return
        self._initialized = True

        self.player_state = player_state
        self.task_recorder = task_recorder
        self._heap = []
        self._task_map = {}
        self._current = {
            "task_id": None,
            "source": "local",
            "folder": None,
            "conflict_mode": "discard",
            "stop_requested": False
        }
        self._history = []
        self._running = False
        self._thread = None
        self._version = 0
        self._executor = ThreadPoolExecutor(max_workers=1)
        self._state_lock = threading.RLock()
        self._refresh_pending = False
        self._refresh_requested = False
        logger.info("[TaskScheduler] 初始化完成")

    def start(self):
        self._load_tasks()
        self._running = True
        self._thread = threading.Thread(target=self._loop, daemon=True, name="TaskScheduler")
        self._thread.start()
        logger.info("[TaskScheduler] 已启动")

    def shutdown(self):
        self._running = False
        if self._thread:
            self._thread.join(timeout=5)
        self._executor.shutdown(wait=False)
        logger.info("[TaskScheduler] 已停止")

    def refresh(self):
        threading.Thread(target=self._do_refresh, daemon=True).start()

    def _do_refresh(self):
        try:
            self._load_tasks()
        finally:
            with self._state_lock:
                if self._refresh_requested:
                    self._refresh_requested = False
                    self._refresh_pending = True
                    threading.Thread(target=self._do_refresh, daemon=True).start()
                else:
                    self._refresh_pending = False

    def stop_current(self):
        with self._state_lock:
            if self._current["task_id"]:
                logger.info(f"[TaskScheduler] 手动停止任务 {self._current['task_id']}")
                self._current["stop_requested"] = True
                self.player_state.stop()
                return True
        return False

    def get_current(self):
        with self._state_lock:
            if self._current["task_id"]:
                return {
                    "id": self._current["task_id"],
                    "source": self._current.get("source", "local"),
                    "folder": self._current["folder"],
                    "conflict_mode": self._current["conflict_mode"]
                }
            return None

    def get_preview(self):
        with self._state_lock:
            top = heapq.nsmallest(3, self._heap) if self._heap else []
            upcoming = []
            for t, task in top:
                if task["id"] in self._task_map:
                    upcoming.append({
                        "id": task["id"],
                        "source": task.get("source", "local"),
                        "folder": task["folder"],
                        "next_trigger": t.strftime("%Y-%m-%d %H:%M")
                    })
            return {
                "current": self.get_current(),
                "history": self._history[:5],
                "upcoming": upcoming
            }

    def _load_tasks(self):
        try:
            tasks = self.task_recorder.get("tasks") or []
        except Exception as e:
            logger.error(f"[TaskScheduler] 读取任务列表失败: {e}")
            return

        with self._state_lock:
            executing_id = self._current["task_id"]
            new_heap = []
            new_map = {}
            now = datetime.now()
            logger.info(f"[TaskScheduler] 加载任务: 共 {len(tasks)} 个")

            for t in tasks:
                try:
                    tid = t.get("id")
                    if not tid:
                        continue
                    if not t.get("enabled", True):
                        continue
                    cron = t.get("cron", "")
                    if not cron:
                        continue

                    if tid == executing_id and tid in self._task_map:
                        old = self._task_map[tid]
                        for k in ("source", "folder", "cron", "duration", "conflict_mode"):
                            if k in t:
                                old[k] = t[k]
                        old.setdefault("source", "local")
                        new_map[tid] = old
                        nt = self._next_trigger(old, now)
                        if nt:
                            old["_next"] = nt
                            heapq.heappush(new_heap, (nt, old))
                    else:
                        tc = dict(t)
                        tc.setdefault("source", "local")
                        nt = self._next_trigger(tc, now)
                        if nt:
                            tc["_next"] = nt
                            heapq.heappush(new_heap, (nt, tc))
                            new_map[tid] = tc
                            logger.info(f"  [加载] 任务 {tid} source={tc.get('source')} folder={tc.get('folder')} cron={cron} 下次触发: {nt}")
                        else:
                            logger.warning(f"  [警告] 任务 {tid} 无法计算下次触发时间 (cron={cron})")
                except Exception as e:
                    logger.error(f"[TaskScheduler] 处理任务异常: {e}")
                    continue

            self._heap = new_heap
            self._task_map = new_map
            self._version += 1
            logger.info(f"[TaskScheduler] 加载完成: 有效任务 {len(self._task_map)} 个, 堆大小 {len(self._heap)}")

    def _loop(self):
        last_heartbeat = 0
        while self._running:
            try:
                now = datetime.now()
                if (now.timestamp() - last_heartbeat) >= 30:
                    logger.info(f"[TaskScheduler] 心跳: 堆大小={len(self._heap)}, 当前任务={self._current['task_id']}")
                    last_heartbeat = now.timestamp()

                with self._state_lock:
                    while self._heap and self._heap[0][1]["id"] not in self._task_map:
                        heapq.heappop(self._heap)

                    if not self._heap:
                        time.sleep(1)
                        continue

                    nt, task = self._heap[0]
                    if nt > now:
                        wait_sec = (nt - now).total_seconds()
                        time.sleep(min(wait_sec, 1))
                        continue

                    heapq.heappop(self._heap)
                    logger.info(f"[TaskScheduler] 触发! 任务 {task['id']} source={task.get('source','local')} folder={task['folder']} cron={task.get('cron')}")

                    if task["id"] not in self._task_map:
                        continue

                    if self._current["task_id"] is not None:
                        mode = task.get("conflict_mode", "discard")
                        if mode == "discard":
                            self._reschedule(task, now)
                            continue
                        elif mode == "wait":
                            heapq.heappush(self._heap, (now + timedelta(seconds=self.WAIT_DELAY), task))
                            continue
                        elif mode == "preempt":
                            self._current["stop_requested"] = True
                            self.player_state.stop()
                            time.sleep(2)

                    self._current = {
                        "task_id": task["id"],
                        "source": task.get("source", "local"),
                        "folder": task["folder"],
                        "conflict_mode": task.get("conflict_mode", "discard"),
                        "stop_requested": False
                    }
                    logger.info(f"[TaskScheduler] 开始执行任务 {task['id']} source={task.get('source','local')} folder={task['folder']}")
                    threading.Thread(target=self._execute, args=(task,), daemon=True).start()
                    self._reschedule(task, now)
                time.sleep(1)
            except Exception as e:
                logger.error(f"[TaskScheduler] 主循环异常: {e}", exc_info=True)
                time.sleep(10)

    def _execute(self, task):
        tid = task["id"]
        source = task.get("source", "local") or "local"
        folder = task["folder"]
        duration = task.get("duration", 20) * 60
        start = time.time()
        end_time = start + duration
        version = self._version
        stop_reason = "duration_expired"

        logger.info(f"[TaskScheduler] 任务 {tid} 开始播放 source={source} folder={folder} duration={duration}s")

        if source == "local":
            try:
                files = self.player_state.router.list_files(folder)
                if not files:
                    logger.error(f"[TaskScheduler] 本地文件夹 {folder} 没有音频文件, 任务终止")
                    return
            except Exception as e:
                logger.error(f"[TaskScheduler] 检查本地文件夹失败: {e}")
                return

        try:
            if not self._play(folder, source):
                logger.error(f"[TaskScheduler] 任务 {tid} 播放失败")
                stop_reason = "play_failed"
                return

            url = self._wait_url()
            if url:
                logger.info(f"[TaskScheduler] 任务 {tid} 播放中 url={url}")
            else:
                logger.warning(f"[TaskScheduler] 任务 {tid} 未能获取到播放 URL")

            recover = 0
            while time.time() < end_time:
                with self._state_lock:
                    if self._current["stop_requested"]:
                        stop_reason = "manual_stop"
                        return
                    if self._current["task_id"] != tid:
                        stop_reason = "preempted"
                        return
                    if self._version != version:
                        stop_reason = "config_changed"
                        return

                try:
                    st = self.player_state.get_status()
                except Exception as e:
                    logger.error(f"[TaskScheduler] 获取状态失败: {e}")
                    time.sleep(3)
                    continue

                if st.get("state") == "stopped":
                    if recover >= self.RECOVER_MAX:
                        stop_reason = "recover_failed"
                        return
                    logger.info(f"[TaskScheduler] 任务 {tid} 设备停止, 尝试恢复 (第{recover+1}次)")
                    time.sleep(2)
                    try:
                        new_status = self.player_state.get_status()
                        if new_status.get("state") == "stopped":
                            if not self._play(folder, source):
                                stop_reason = "play_failed"
                                return
                            recover += 1
                            new_url = self._wait_url()
                            if new_url:
                                url = new_url
                        else:
                            logger.info(f"[TaskScheduler] 任务 {tid} 设备已恢复")
                    except Exception as e:
                        logger.warning(f"[TaskScheduler] 任务 {tid} 检查状态异常: {e}")
                    time.sleep(3)
                    continue

                cu = st.get("url", "")
                if url and cu:
                    try:
                        cf = self._folder(cu)
                        tf = self._folder(url)
                        if cf and tf and cf != tf:
                            stop_reason = "url_changed"
                            return
                    except Exception:
                        pass

                new_url = st.get("url", "")
                if new_url:
                    url = new_url
                time.sleep(self.CHECK_INTERVAL)

            self.player_state.stop()
            logger.info(f"[TaskScheduler] 任务 {tid} 正常结束")

        except Exception as e:
            logger.error(f"[TaskScheduler] 任务 {tid} 异常: {e}", exc_info=True)
            stop_reason = "exception"
        finally:
            with self._state_lock:
                self._current["task_id"] = None
                self._current["source"] = "local"
                self._current["folder"] = None
                self._current["stop_requested"] = False
                self._history.insert(0, {
                    "id": tid,
                    "source": source,
                    "folder": folder,
                    "executed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "stop_reason": stop_reason,
                    "duration": duration,
                    "actual_duration": time.time() - start if start else 0
                })
                if len(self._history) > 5:
                    self._history.pop()

    def _play(self, folder, source="local"):
        """统一调用 player_state.resume(folder, source)"""
        try:
            f = self._executor.submit(self.player_state.resume, folder=folder, source=source)
            ok, msg = f.result(timeout=self.PLAY_TIMEOUT)
            return bool(ok)
        except TimeoutError:
            logger.error(f"[TaskScheduler] 播放超时: source={source} folder={folder}")
            return False
        except Exception as e:
            logger.error(f"[TaskScheduler] 播放异常: {e}")
            return False

    def _wait_url(self):
        for _ in range(10):
            time.sleep(0.5)
            try:
                url = self.player_state.get_status().get("url", "")
                if url:
                    return url
            except Exception:
                continue
        return None

    def _reschedule(self, task, now):
        nt = self._next_trigger(task, now)
        if nt:
            task["_next"] = nt
            heapq.heappush(self._heap, (nt, task))

    def _next_trigger(self, task, now):
        cron = task.get("cron", "")
        if not cron:
            return None
        return get_next_cron_time(cron, now)

    def _folder(self, url):
        """兼容 /audio/<folder>/<file> 和 /media/local|minio/.../<file>"""
        try:
            u = unquote(url.split('?', 1)[0])
            m = re.search(r'/audio/(.+)/[^/]+$', u)
            if m:
                return m.group(1)
            m = re.search(r'/media/(?:local|minio/[^/]+)/(.+)/[^/]+$', u)
            if m:
                return m.group(1)
            return ""
        except Exception:
            return ""



