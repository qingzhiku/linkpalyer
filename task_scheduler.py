import threading
import time
import heapq
import re
import logging
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, TimeoutError

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s', force=True)
logger = logging.getLogger(__name__)


# ============================================================
# Cron 解析（纯 Python，不依赖外部库）
# ============================================================

def _parse_field(field, low, high):
    """解析 cron 单个字段，支持 * 数字 范围 步进 逗号列表"""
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
    """解析标准 5 位 cron 表达式"""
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
    """计算 cron 表达式的下一次执行时间"""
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
        """启动调度器"""
        self._load_tasks()
        self._running = True
        self._thread = threading.Thread(target=self._loop, daemon=True, name="TaskScheduler")
        self._thread.start()
        logger.info("[TaskScheduler] 已启动")

    def shutdown(self):
        """停止调度器"""
        self._running = False
        if self._thread:
            self._thread.join(timeout=5)
        self._executor.shutdown(wait=False)
        logger.info("[TaskScheduler] 已停止")

    def refresh(self):
        """任务列表变更时刷新（异步，保障最后一次执行）"""
        threading.Thread(target=self._do_refresh, daemon=True).start()

    def _do_refresh(self):
        """后台执行刷新"""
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
        """手动停止当前任务"""
        with self._state_lock:
            if self._current["task_id"]:
                logger.info(f"[TaskScheduler] 手动停止任务 {self._current['task_id']}")
                self._current["stop_requested"] = True
                self.player_state.stop()
                return True
        return False

    def get_current(self):
        """获取当前执行的任务"""
        with self._state_lock:
            if self._current["task_id"]:
                return {
                    "id": self._current["task_id"],
                    "folder": self._current["folder"],
                    "conflict_mode": self._current["conflict_mode"]
                }
            return None

    def get_preview(self):
        """获取执行历史和即将执行的任务"""
        with self._state_lock:
            top = heapq.nsmallest(3, self._heap) if self._heap else []
            upcoming = []
            for t, task in top:
                if task["id"] in self._task_map:
                    upcoming.append({
                        "id": task["id"],
                        "folder": task["folder"],
                        "next_trigger": t.strftime("%Y-%m-%d %H:%M")
                    })
            return {
                "current": self.get_current(),
                "history": self._history[:5],
                "upcoming": upcoming
            }

    def _load_tasks(self):
        """从任务记录器加载任务"""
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
                    enabled = t.get("enabled", True)
                    cron = t.get("cron", "")
                    if not enabled:
                        logger.debug(f"  [跳过] 任务 {tid} 已禁用")
                        continue
                    if not cron:
                        logger.debug(f"  [跳过] 任务 {tid} 无 cron 表达式")
                        continue

                    if tid == executing_id and tid in self._task_map:
                        old = self._task_map[tid]
                        for k in ("folder", "cron", "duration", "conflict_mode"):
                            if k in t:
                                old[k] = t[k]
                        new_map[tid] = old
                        nt = self._next_trigger(old, now)
                        if nt:
                            old["_next"] = nt
                            heapq.heappush(new_heap, (nt, old))
                            logger.debug(f"  [保留] 任务 {tid} 下次触发: {nt}")
                    else:
                        tc = dict(t)
                        nt = self._next_trigger(tc, now)
                        if nt:
                            tc["_next"] = nt
                            heapq.heappush(new_heap, (nt, tc))
                            new_map[tid] = tc
                            logger.info(f"  [加载] 任务 {tid} folder={tc.get('folder')} cron={cron} 下次触发: {nt}")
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
        """每秒检查堆顶"""
        last_heartbeat = 0
        while self._running:
            try:
                now = datetime.now()
                if (now.timestamp() - last_heartbeat) >= 30:
                    logger.info(f"[TaskScheduler] 心跳: 堆大小={len(self._heap)}, 当前任务={self._current['task_id']}")
                    last_heartbeat = now.timestamp()

                with self._state_lock:
                    while self._heap and self._heap[0][1]["id"] not in self._task_map:
                        removed = heapq.heappop(self._heap)
                        logger.debug(f"[TaskScheduler] 清理已删除任务: {removed[1]['id']}")

                    if not self._heap:
                        time.sleep(1)
                        continue

                    nt, task = self._heap[0]
                    if nt > now:
                        wait_sec = (nt - now).total_seconds()
                        if 0 < wait_sec <= 60:
                            logger.info(f"[TaskScheduler] 等待任务 {task['id']} 触发, 还剩 {int(wait_sec)} 秒")
                        time.sleep(min(wait_sec, 1))
                        continue

                    heapq.heappop(self._heap)
                    logger.info(f"[TaskScheduler] 触发! 任务 {task['id']} folder={task['folder']} cron={task.get('cron')}")

                    if task["id"] not in self._task_map:
                        logger.warning(f"[TaskScheduler] 任务 {task['id']} 已不在任务列表中, 跳过")
                        continue

                    if self._current["task_id"] is not None:
                        mode = task.get("conflict_mode", "discard")
                        if mode == "discard":
                            logger.info(f"[TaskScheduler] 冲突=discard, 跳过任务 {task['id']}")
                            self._reschedule(task, now)
                            continue
                        elif mode == "wait":
                            logger.info(f"[TaskScheduler] 冲突=wait, 延迟任务 {task['id']}")
                            heapq.heappush(self._heap, (now + timedelta(seconds=self.WAIT_DELAY), task))
                            continue
                        elif mode == "preempt":
                            logger.info(f"[TaskScheduler] 冲突=preempt, 抢占任务 {task['id']}")
                            self._current["stop_requested"] = True
                            self.player_state.stop()
                            time.sleep(2)

                    self._current = {
                        "task_id": task["id"],
                        "folder": task["folder"],
                        "conflict_mode": task.get("conflict_mode", "discard"),
                        "stop_requested": False
                    }
                    logger.info(f"[TaskScheduler] 开始执行任务 {task['id']} folder={task['folder']}")
                    threading.Thread(target=self._execute, args=(task,), daemon=True).start()
                    self._reschedule(task, now)
                time.sleep(1)

            except Exception as e:
                logger.error(f"[TaskScheduler] 主循环异常: {e}", exc_info=True)
                time.sleep(10)

    def _execute(self, task):
        """执行任务（独立线程）"""
        tid = task["id"]
        folder = task["folder"]
        duration = task.get("duration", 20) * 60
        start = time.time()
        end_time = start + duration  # 锁死的结束时间
        version = self._version
        stop_reason = "duration_expired"

        logger.info(f"[TaskScheduler] 任务 {tid} 开始播放 folder={folder} duration={duration}s, 将于 {datetime.fromtimestamp(end_time).strftime('%Y-%m-%d %H:%M:%S')} 结束")

        files = self.player_state.router.list_files(folder)
        if not files:
            logger.error(f"[TaskScheduler] 文件夹 {folder} 没有音频文件, 任务终止")
            return

        try:
            if not self._play(folder):
                logger.error(f"[TaskScheduler] 任务 {tid} 播放失败")
                stop_reason = "play_failed"
                return

            url = self._wait_url()
            if url:
                logger.info(f"[TaskScheduler] 任务 {tid} 播放中 url={url}")
            else:
                logger.warning(f"[TaskScheduler] 任务 {tid} 未能获取到播放 URL")

            recover = 0
            while time.time() < end_time:  # 用绝对时间比较
                with self._state_lock:
                    if self._current["stop_requested"]:
                        logger.info(f"[TaskScheduler] 任务 {tid} 被手动停止")
                        stop_reason = "manual_stop"
                        return
                    if self._current["task_id"] != tid:
                        logger.info(f"[TaskScheduler] 任务 {tid} 被抢占")
                        stop_reason = "preempted"
                        return
                    if self._version != version:
                        logger.info(f"[TaskScheduler] 任务 {tid} 配置已变更, 退出")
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
                        logger.info(f"[TaskScheduler] 任务 {tid} 达到最大恢复次数，结束")
                        stop_reason = "recover_failed"
                        return
                    logger.info(f"[TaskScheduler] 任务 {tid} 设备停止, 尝试恢复 (第{recover+1}次)")
                    time.sleep(2)
                    try:
                        new_status = self.player_state.get_status()
                        if new_status.get("state") == "stopped":
                            if not self._play(folder):
                                logger.error(f"[TaskScheduler] 任务 {tid} 恢复播放失败")
                                stop_reason = "play_failed"
                                return
                            recover += 1
                            new_url = self._wait_url()
                            if new_url:
                                url = new_url
                                logger.info(f"[TaskScheduler] 任务 {tid} 恢复后获取到 URL: {url[:60]}...")
                        else:
                            logger.info(f"[TaskScheduler] 任务 {tid} 设备已恢复，不需要重新播放")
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
                            logger.info(f"[TaskScheduler] 任务 {tid} 被手动切换 (从 {tf} 到 {cf}), 退出")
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
                self._current["folder"] = None
                self._current["stop_requested"] = False
                self._history.insert(0, {
                    "id": tid,
                    "folder": folder,
                    "executed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "stop_reason": stop_reason,
                    "duration": duration,
                    "actual_duration": time.time() - start if start else 0
                })
                if len(self._history) > 5:
                    self._history.pop()

    def _play(self, folder):
        """播放（带超时）"""
        f = self._executor.submit(self.player_state.resume, folder=folder)
        try:
            ok, msg = f.result(timeout=self.PLAY_TIMEOUT)
            return ok
        except TimeoutError:
            logger.error(f"[TaskScheduler] 播放超时: {folder}")
            return False
        except Exception as e:
            logger.error(f"[TaskScheduler] 播放异常: {e}")
            return False

    def _wait_url(self):
        """等待设备返回 URL"""
        for i in range(10):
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
            logger.debug(f"[TaskScheduler] 任务 {task['id']} 下次触发: {nt}")
        else:
            logger.warning(f"[TaskScheduler] 任务 {task['id']} 无法计算下次触发时间")

    def _next_trigger(self, task, now):
        cron = task.get("cron", "")
        if not cron:
            return None
        next_time = get_next_cron_time(cron, now)
        if next_time:
            logger.debug(f"[TaskScheduler] cron={cron} 下次执行: {next_time}")
        else:
            logger.warning(f"[TaskScheduler] 无法计算下次触发时间: cron={cron}")
        return next_time

    def _folder(self, url):
        try:
            from urllib.parse import unquote
            m = re.search(r'/audio/(.+)/[^/]+$', unquote(url))
            return m.group(1) if m else ""
        except:
            return ""