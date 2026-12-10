import os
import json
import time
import random
import shutil
import logging
import urllib.parse
from pathlib import Path
from datetime import datetime
from threading import Thread
from ftfy import fix_text
import requests

from flask import Flask, request, jsonify, render_template, send_from_directory
from flask_cors import CORS
from jinja2 import Environment

from player import LinkPlayController, PlayerRouter, PlayerRecorder, PlayerState
from json_recorder import JsonRecorder
from task_scheduler import TaskScheduler

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s', force=True)
logger = logging.getLogger(__name__)

app = Flask(__name__, template_folder='templates')

CORS(app, supports_credentials=True, max_age=86400)
# 创建自定义环境，把 Jinja2 的 {{ }} 改成 {[ ]}避免与vue冲突
app.jinja_env.block_start_string = '{[%'
app.jinja_env.block_end_string = '%]}'
app.jinja_env.variable_start_string = '{['
app.jinja_env.variable_end_string = ']}'
app.jinja_env.comment_start_string = '{#'
app.jinja_env.comment_end_string = '#}'

BASE_DIR = Path(__file__).parent.resolve()
CONFIG_PATH = BASE_DIR / 'config.json'
PROGRESS_PATH = BASE_DIR / 'progress.json'
TASK_PATH = BASE_DIR / 'tasks.json'

DEFAULT_CONFIG = {
    "linkplay_ip": "",
    "linkplay_port": 80,
    "volume": 70,
    "local_ip": "",
    "local_port": 8080,
    "use_https": False,
    "audio_local_path": str(BASE_DIR / "audio")
}

# ========== 全局组件初始化 ==========

def load_config():
    if not CONFIG_PATH.exists():
        save_config(DEFAULT_CONFIG)
        return DEFAULT_CONFIG.copy()
    with open(CONFIG_PATH, 'r', encoding='utf-8') as f:
        config = json.load(f)
    merged = DEFAULT_CONFIG.copy()
    merged.update(config)
    return merged

def save_config(config):
    user_path = config.get("audio_local_path", "")
    if not user_path.startswith(str(BASE_DIR / "audio")):
        config["audio_local_path"] = str(BASE_DIR / "audio")
    with open(CONFIG_PATH, 'w', encoding='utf-8') as f:
        json.dump(config, f, ensure_ascii=False, indent=2)
    return True

def init_player_components():
    """初始化 Player 三件套"""
    config = load_config()
    
    router = PlayerRouter(
        audio_base_path=config.get("audio_local_path"),
        local_ip=config.get("local_ip", ""),
        local_port=config.get("local_port", 8080)
    )
    
    recorder = PlayerRecorder(PROGRESS_PATH)
    
    controller = LinkPlayController(config)
    
    state = PlayerState(controller=controller, router=router, recorder=recorder)
    state.start()
    
    return state

# 初始化全局 PlayerState、scheduler 单例
player_state = init_player_components()
task_recorder = JsonRecorder(TASK_PATH)
scheduler = TaskScheduler(player_state, task_recorder)
scheduler.start()

# ========== 页面路由 ==========

@app.route('/')
def index():
    config = load_config()
    status = "在线" if player_state.controller.is_online() else "离线"
    return render_template('index.html', status=status, config=config)

@app.route('/files')
def files_page():
    #config = load_config()
    #audio_path = Path(config["audio_local_path"])
    #folders = []
    #if audio_path.exists():
    #    for item in sorted(audio_path.iterdir()):
    #        if item.is_dir():
    #            files = [f.name for f in sorted(item.iterdir()) if f.suffix in ['.mp3', '.wav', '.m4a']]
    #            folders.append({"name": item.name, "files": files[:20], "count": len(files)})
    #return render_template('files.html', folders=folders, audio_path=str(audio_path))
    """文件管理页面入口"""
    config = load_config()
    audio_path = Path(config["audio_local_path"])
    return render_template('files.html', audio_path=str(audio_path))

@app.route('/tasks')
def tasks_page():
    progress = player_state.recorder.get_all()
    tasks = progress.get("tasks", [])
    if not isinstance(tasks, list):
        tasks = []
    return render_template('tasks.html', tasks=tasks)

@app.route('/config')
def config_page():
    config = load_config()
    return render_template('config.html', config=config)

@app.route('/audio/<path:filename>')
def serve_audio(filename):
    config = load_config()
    audio_path = Path(config["audio_local_path"])
    if not (audio_path / filename).exists():
        return jsonify({"error": "File not found"}), 404
    return send_from_directory(audio_path, filename)

@app.route('/static/<path:filename>')
def serve_static(filename):
    static_dir = os.path.join(os.path.dirname(__file__), 'static')
    return send_from_directory(static_dir, filename)

# ========== API 路由 ==========

# === 配置相关 ===

@app.route('/api/config', methods=['GET', 'POST'])
def api_config():
    if request.method == 'POST':
        data = request.json
        new_config = {
            "linkplay_ip": data.get("ip", ""),
            "linkplay_port": int(data.get("port", 80)),
            "volume": int(data.get("volume", 70)),
            "local_ip": data.get("local_ip", ""),
            "local_port": int(data.get("local_port", 8080)),
            "use_https": data.get("use_https", False),
            "audio_local_path": data.get("local_path", str(BASE_DIR / "audio"))
        }
        if save_config(new_config):
            # 热更新控制器配置
            try:
                if player_state and player_state.controller:
                    player_state.controller.update_config(
                        ip=new_config["linkplay_ip"],
                        port=new_config["linkplay_port"],
                        volume=new_config["volume"]
                    )
            except Exception as e:
                logger.warning(f"配置热更新失败: {e}")
            return jsonify({"success": True})
        return jsonify({"success": False, "error": "保存失败"}), 400
    return jsonify(load_config())

@app.route('/api/test', methods=['GET', 'POST'])
def api_test():
    if request.method == 'POST':
        data = request.json or {}
        ip = data.get("ip", "")
        port = data.get("port", 80)
    else:
        config = load_config()
        ip = config.get("linkplay_ip", "")
        port = config.get("linkplay_port", 80)
    
    if not ip:
        return jsonify({"success": False, "msg": "请先配置设备IP"}), 400
    
    # 临时创建控制器测试连接
    temp_config = {
        "linkplay_ip": ip,
        "linkplay_port": port,
        "volume": 70
    }
    ctrl = LinkPlayController(temp_config)
    
    if ctrl.is_online():
        return jsonify({"success": True, "msg": f"连接成功 ({ip}:{port})"})
    return jsonify({"success": False, "msg": f"连接失败，请检查 {ip}:{port}"}), 500

@app.route('/api/play-test', methods=['POST'])
def api_play_test():
    """播放测试音"""
    config = load_config()
    audio_path = Path(config["audio_local_path"])
    
    # 找第一个音频文件
    test_file = None
    folder_name = ""
    if audio_path.exists():
        root_files = sorted([f for f in audio_path.iterdir() if f.is_file() and f.suffix in ['.mp3', '.wav', '.m4a']])
        if root_files:
            test_file = root_files[0]
        else:
            for item in sorted(audio_path.iterdir()):
                if item.is_dir():
                    files = sorted([f for f in item.iterdir() if f.suffix in ['.mp3', '.wav', '.m4a']])
                    if files:
                        test_file = files[0]
                        folder_name = item.name
                        break
    
    if not test_file:
        return jsonify({
            "success": False, 
            "error": "未找到测试音频文件",
            "hint": "请先在音频目录中放入 MP3 文件"
        }), 400
    
    # 用 PlayerState 播放
    success, msg = player_state.play(folder_name, test_file.name, is_manual=True)
    
    if not success:
        return jsonify({"success": False, "error": f"播放失败: {msg}"}), 500
    
    # 获取播放状态
    status = player_state.get_status()
    
    # 20秒后自动停止
    def auto_stop():
        time.sleep(20)
        player_state.stop(is_manual=False)
    Thread(target=auto_stop, daemon=True).start()
    
    return jsonify({
        "success": True,
        "msg": f"正在播放: {folder_name}/{test_file.name}（20秒后自动停止）",
        "playing": True,
        "status": status.get("state", "unknown")
    })

# === 播放相关 ===

@app.route('/api/play', methods=['POST'])
def api_play():
    """播放文件或文件夹"""
    data = request.json
    config = load_config()
    audio_base = Path(config["audio_local_path"])
    
    # 1. 优先处理 file 参数：直接播放文件
    file_param = data.get("file")
    if file_param:
        file_path = audio_base / file_param
        if not file_path.exists() or not file_path.is_file():
            return jsonify({"success": False, "error": f"文件不存在: {file_param}"}), 400
        
        success, msg = player_state.play_url(
            player_state.router.local_to_url(file_path),
            is_manual=True
        )
        return jsonify({"success": success, "msg": msg})
    
    # 2. 处理 folder 参数：断点续播或从头播放
    folder = data.get("folder")
    if not folder:
        return jsonify({"success": False, "error": "缺少文件或文件夹参数"}), 400
    
    folder_path = audio_base / folder
    if not folder_path.exists() or not folder_path.is_dir():
        return jsonify({"success": False, "error": f"文件夹不存在: {folder}"}), 400
    
    success, msg = player_state.resume(folder)
    return jsonify({"success": success, "msg": msg})

@app.route('/api/stop', methods=['POST'])
def api_stop():
    """停止播放"""
    success, msg = player_state.stop(is_manual=True)
    if success:
        return jsonify({"success": True, "msg": msg})
    return jsonify({"success": False, "error": msg}), 500

@app.route('/api/resume', methods=['POST'])
def api_resume():
    """恢复播放"""
    data = request.json or {}
    url = data.get("url", "").strip()
    
    if not url:
        return jsonify({"success": False, "error": "缺少播放地址"}), 400
    
    local_path = player_state.router.url_to_local(url)
    if not local_path or not local_path.exists():
        return jsonify({"success": False, "error": "文件不存在"}), 404
    
    folder_key = str(local_path.parent)
    checkpoint = player_state.recorder.get(folder_key)
    
    if checkpoint:
        position_ms = checkpoint.get("position_ms", 0)
        duration_ms = checkpoint.get("duration_ms", 0)
        
        # 播放完毕（剩余少于5秒视为完毕）
        if duration_ms > 0 and position_ms >= duration_ms - 5000:
            folder = str(local_path.parent.relative_to(player_state.router.audio_base))
            files = player_state.router.list_files(folder)
            if files:
                success, msg = player_state.play(folder, files[0], is_manual=True)
                return jsonify({"success": success, "msg": msg})
            return jsonify({"success": False, "error": "文件夹为空"}), 400
        
        # 有断点且未播完，从文件夹恢复（resume 内部会根据断点找到具体文件）
        folder = str(local_path.parent.relative_to(player_state.router.audio_base))
        success, msg = player_state.resume(folder)
        return jsonify({"success": success, "msg": msg})
    
    # 没有断点，从头播放
    folder = str(local_path.parent.relative_to(player_state.router.audio_base))
    success, msg = player_state.play(folder, local_path.name, is_manual=True)
    return jsonify({"success": success, "msg": msg})

@app.route('/api/next', methods=['POST'])
def api_next():
    """下一首"""
    success, msg = player_state.next_track(is_manual=True)
    if success:
        return jsonify({"success": True, "msg": msg})
    return jsonify({"success": False, "error": msg}), 500

@app.route('/api/prev', methods=['POST'])
def api_prev():
    """上一首"""
    success, msg = player_state.prev_track(is_manual=True)
    if success:
        return jsonify({"success": True, "msg": msg})
    return jsonify({"success": False, "error": msg}), 500

@app.route('/api/volume', methods=['GET', 'POST'])
def api_volume():
    """获取或设置音量"""
    if request.method == 'POST':
        data = request.json
        volume = int(data.get("volume", 70))
        success, msg = player_state.controller.set_volume(volume, is_manual=True)
        if success:
            config = load_config()
            config["volume"] = volume
            save_config(config)
            return jsonify({"success": True, "msg": msg, "volume": volume})
        return jsonify({"success": False, "error": msg}), 500
    
    # GET 请求：获取当前音量
    volume = player_state.controller.get_volume()
    return jsonify({"volume": volume})

# === 文件管理相关 ===

@app.route('/api/files', methods=['GET', 'POST', 'DELETE'])
def api_files():
    """文件管理"""
    
    if request.method == 'GET':
        # 获取当前目录文件列表
        path = request.args.get("path", "")
        page = int(request.args.get("page", 1))
        page_size = int(request.args.get("page_size", 20))
        
        config = load_config()
        audio_base = Path(config["audio_local_path"])
        target = audio_base / path if path else audio_base
        
        if not target.exists() or not target.is_dir():
            return jsonify({"error": "目录不存在"}), 404
        
        # 获取所有条目，统一成一个列表
        all_items = sorted(target.iterdir(), key=lambda x: (not x.is_dir(), x.name.lower()))
        
        items = []
        for item in all_items:
            stat = item.stat()
            suffix = item.suffix.lower() if not item.is_dir() else ""
            is_audio = suffix in ['.mp3', '.wav', '.m4a', '.flac', '.ogg', '.aac', '.wma']
            
            entry = {
                "name": item.name,
                "type": "folder" if item.is_dir() else ("audio" if is_audio else "other"),
                "size": stat.st_size if not item.is_dir() else 0,
                "suffix": suffix,
                "modified_time": time.strftime('%Y-%m-%d %H:%M', time.localtime(stat.st_mtime)),
                # 隐藏字段
                "url": "",          # 文件的播放 URL
                "folder_path": "",  # 相对于 audio_base 的文件夹路径
                "full_path": ""     # 相对于 audio_base 的完整路径
            }
            
            if item.is_dir():
                entry["folder_path"] = (Path(path) / item.name).as_posix() if path else item.name
                entry["full_path"] = entry["folder_path"]
            else:
                rel_path = Path(path) / item.name if path else Path(item.name)
                entry["full_path"] = rel_path.as_posix()
                entry["folder_path"] = (Path(path) if path else Path()).as_posix()
                entry["url"] = f"/audio/{rel_path.as_posix()}"
            
            items.append(entry)
        
        # 分页
        total = len(items)
        start = (page - 1) * page_size
        end = start + page_size
        page_items = items[start:end]
        
        return jsonify({
            "items": page_items,
            "total": total,
            "page": page,
            "page_size": page_size,
            "current_path": path
        })
    
    elif request.method == 'POST':
        # 上传文件
        if 'file' not in request.files:
            return jsonify({"success": False, "error": "没有选择文件"})
        
        file = request.files['file']
        path = request.form.get("path", "")
        
        if file.filename == '':
            return jsonify({"success": False, "error": "文件名为空"})
        
        config = load_config()
        audio_base = Path(config["audio_local_path"])
        save_dir = audio_base / path if path else audio_base
        save_dir.mkdir(parents=True, exist_ok=True)
        
        save_path = save_dir / file.filename
        
        counter = 1
        while save_path.exists():
            stem = Path(file.filename).stem
            suffix = Path(file.filename).suffix
            save_path = save_dir / f"{stem}_{counter}{suffix}"
            counter += 1
        
        try:
            file.save(str(save_path))
            return jsonify({"success": True, "msg": f"{file.filename} 上传成功"})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)})
    
    elif request.method == 'DELETE':
        # 删除文件
        data = request.get_json()
        path = data.get("path", "")
        name = data.get("name", "").strip()
        
        if not name:
            return jsonify({"success": False, "error": "文件名不能为空"})
        
        config = load_config()
        audio_base = Path(config["audio_local_path"])
        target = audio_base / path / name if path else audio_base / name
        
        if not target.exists():
            return jsonify({"success": False, "error": "文件不存在"})
        
        try:
            target.unlink()
            return jsonify({"success": True, "msg": f"{name} 已删除"})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)})

@app.route('/api/files/search', methods=['GET'])
def api_files_search():
    """搜索文件（递归所有子目录，不分目录文件，只要名字匹配就展示）"""
    keyword = request.args.get("q", "").strip()
    page = int(request.args.get("page", 1))
    page_size = int(request.args.get("page_size", 50))
    
    if not keyword:
        return jsonify({"results": [], "total": 0, "page": 1, "page_size": page_size})
    
    config = load_config()
    audio_base = Path(config["audio_local_path"])
    
    results = []
    
    # 递归搜索所有子目录，目录和文件都搜
    for item_path in audio_base.rglob("*"):
        if keyword.lower() in item_path.name.lower():
            rel_path = item_path.relative_to(audio_base)
            parts = list(rel_path.parts)
            name = parts[-1]
            parent_path = "/".join(parts[:-1]) if len(parts) > 1 else ""
            suffix = item_path.suffix.lower() if not item_path.is_dir() else ""
            is_audio = suffix in ['.mp3', '.wav', '.m4a', '.flac', '.ogg', '.aac', '.wma']
            
            entry = {
                "name": name,
                "type": "folder" if item_path.is_dir() else ("audio" if is_audio else "other"),
                "size": item_path.stat().st_size if not item_path.is_dir() else 0,
                "suffix": suffix,
                "modified_time": time.strftime('%Y-%m-%d %H:%M', time.localtime(item_path.stat().st_mtime)),
                # 隐藏字段
                "path": parent_path,
                "full_path": rel_path.as_posix(),
                "url": f"/audio/{rel_path.as_posix()}" if not item_path.is_dir() else "",
                "folder_path": parent_path
            }
            
            results.append(entry)
    
    # 排序：目录在前，文件在后，按名称排序
    results.sort(key=lambda x: (x["type"] != "folder", x["name"].lower()))
    
    total = len(results)
    start = (page - 1) * page_size
    end = start + page_size
    page_results = results[start:end]
    
    return jsonify({
        "results": page_results,
        "total": total,
        "page": page,
        "page_size": page_size
    })

@app.route('/api/files/copy', methods=['POST'])
def api_files_copy():
    """复制文件或文件夹（支持批量）"""
    data = request.json
    sources = data.get("sources", [])   # 源路径列表
    target = data.get("target", "")     # 目标目录
    
    if not sources:
        return jsonify({"success": False, "error": "缺少源文件列表"}), 400
    
    config = load_config()
    audio_base = Path(config["audio_local_path"])
    
    results = []
    success_count = 0
    fail_count = 0
    
    for src in sources:
        src_path = audio_base / src
        name = src_path.name
        dst_path = audio_base / target / name if target else audio_base / name
        
        result = {"src": src, "dst": str(dst_path.relative_to(audio_base)), "success": False, "error": None}
        
        if not src_path.exists():
            result["error"] = f"源路径不存在: {src}"
        elif dst_path.exists():
            result["error"] = f"目标已存在: {name}"
        else:
            try:
                if src_path.is_dir():
                    shutil.copytree(src_path, dst_path)
                else:
                    shutil.copy2(src_path, dst_path)
                result["success"] = True
                success_count += 1
            except Exception as e:
                result["error"] = str(e)
                fail_count += 1
        
        results.append(result)
    
    return jsonify({
        "success": True,
        "results": results,
        "success_count": success_count,
        "fail_count": fail_count
    })

@app.route('/api/files/move', methods=['POST'])
def api_files_move():
    """移动文件或文件夹（支持批量）"""
    data = request.json
    sources = data.get("sources", [])   # 源路径列表
    target = data.get("target", "")     # 目标目录
    
    if not sources:
        return jsonify({"success": False, "error": "缺少源文件列表"}), 400
    
    config = load_config()
    audio_base = Path(config["audio_local_path"])
    
    results = []
    success_count = 0
    fail_count = 0
    
    for src in sources:
        src_path = audio_base / src
        name = src_path.name
        dst_path = audio_base / target / name if target else audio_base / name
        
        result = {"src": src, "dst": str(dst_path.relative_to(audio_base)), "success": False, "error": None}
        
        if not src_path.exists():
            result["error"] = f"源路径不存在: {src}"
        elif dst_path.exists():
            result["error"] = f"目标已存在: {name}"
        else:
            try:
                shutil.move(str(src_path), str(dst_path))
                result["success"] = True
                success_count += 1
            except Exception as e:
                result["error"] = str(e)
                fail_count += 1
        
        results.append(result)
    
    return jsonify({
        "success": True,
        "results": results,
        "success_count": success_count,
        "fail_count": fail_count
    })

@app.route('/api/directory', methods=['POST', 'DELETE'])
def api_directory():
    """目录管理"""
    data = request.get_json()
    path = data.get("path", "")
    name = data.get("name", "").strip()
    
    if not name:
        return jsonify({"success": False, "error": "名称不能为空"})
    
    config = load_config()
    audio_base = Path(config["audio_local_path"])
    target = audio_base / path / name if path else audio_base / name
    
    if request.method == 'POST':
        try:
            target.mkdir(parents=True, exist_ok=True)
            return jsonify({"success": True, "msg": f"文件夹 {name} 创建成功"})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)})
    
    elif request.method == 'DELETE':
        if not target.exists():
            return jsonify({"success": False, "error": "文件夹不存在"})
        
        try:
            import shutil
            shutil.rmtree(target)
            return jsonify({"success": True, "msg": f"文件夹 {name} 已删除"})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)})

@app.route('/api/rename', methods=['POST'])
def api_rename():
    """重命名文件或文件夹"""
    data = request.json
    path = data.get("path", "")       # 当前所在目录（相对于 audio_base）
    old_name = data.get("old_name")   # 旧名称
    new_name = data.get("new_name")   # 新名称
    
    if not old_name or not new_name:
        return jsonify({"success": False, "error": "缺少参数"}), 400
    
    config = load_config()
    audio_base = Path(config["audio_local_path"])
    
    # 构建完整路径
    source = audio_base / path / old_name if path else audio_base / old_name
    target = audio_base / path / new_name if path else audio_base / new_name
    
    if not source.exists():
        return jsonify({"success": False, "error": f"源文件不存在: {old_name}"}), 404
    
    if target.exists():
        return jsonify({"success": False, "error": f"目标名称已存在: {new_name}"}), 409
    
    try:
        source.rename(target)
        return jsonify({"success": True, "msg": f"{old_name} → {new_name}"})
    except Exception as e:
        return jsonify({"success": False, "error": f"重命名失败: {str(e)}"}), 500

@app.route('/api/files/read', methods=['POST'])
def api_files_read():
    """读取文件内容"""
    data = request.json
    path = data.get("path", "")
    if not path:
        return jsonify({"success": False, "error": "缺少路径"}), 400
    
    config = load_config()
    audio_base = Path(config["audio_local_path"])
    file_path = audio_base / path
    
    if not file_path.exists() or not file_path.is_file():
        return jsonify({"success": False, "error": "文件不存在"}), 404
    
    # 限制只能读取文本文件
    text_extensions = {'.txt', '.md', '.json', '.xml', '.csv', '.log', 
                       '.html', '.css', '.js', '.py', '.java', '.c', '.cpp',
                       '.yaml', '.yml', '.ini', '.conf', '.sh', '.bat'}
    ext = file_path.suffix.lower()
    
    if ext not in text_extensions:
        return jsonify({"success": False, "error": "不支持编辑该类型文件"}), 415
    
    try:
        content = file_path.read_text(encoding='utf-8')
        return jsonify({"success": True, "content": content})
    except UnicodeDecodeError:
        return jsonify({"success": False, "error": "文件不是UTF-8编码"}), 400


@app.route('/api/files/write', methods=['POST'])
def api_files_write():
    """保存文件内容"""
    data = request.json
    path = data.get("path", "")
    content = data.get("content", "")
    
    if not path:
        return jsonify({"success": False, "error": "缺少路径"}), 400
    
    config = load_config()
    audio_base = Path(config["audio_local_path"])
    file_path = audio_base / path
    
    if not file_path.exists() or not file_path.is_file():
        return jsonify({"success": False, "error": "文件不存在"}), 404
    
    try:
        file_path.write_text(content, encoding='utf-8')
        return jsonify({"success": True, "msg": "保存成功"})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500

# === 定时任务管理相关 ===

@app.route('/api/tasks', methods=['GET', 'POST'])
def api_tasks():
    if request.method == 'POST':
        data = request.json
        tasks = task_recorder.get("tasks") or []
        tasks.append({
            "id": f"{int(time.time() * 1000)}_{random.randint(1000, 9999)}",
            "folder": data.get("folder"),
            "cron": data.get("cron", ""),
            "duration": int(data.get("duration", 20)),
            "enabled": True,
            "start_date": data.get("start_date", "")
        })
        task_recorder.set("tasks", tasks)
        scheduler.refresh()
        return jsonify({"success": True})
    
    tasks = task_recorder.get("tasks") or []
    tasks.sort(key=lambda t: t.get("id", ""), reverse=True)
    return jsonify({"tasks": tasks})

@app.route('/api/tasks/update', methods=['POST'])
def api_tasks_update():
    data = request.json
    task_id = data.get("id")
    if not task_id:
        return jsonify({"success": False, "error": "缺少任务ID"}), 400
    
    tasks = task_recorder.get("tasks") or []
    for t in tasks:
        if t.get("id") == task_id:
            t["folder"] = data.get("folder", t.get("folder"))
            t["cron"] = data.get("cron", t.get("cron", ""))
            t["duration"] = int(data.get("duration", t.get("duration", 20)))
            t["start_date"] = data.get("start_date", t.get("start_date", ""))
            break
    else:
        return jsonify({"success": False, "error": "未找到任务"}), 404
    
    task_recorder.set("tasks", tasks)
    scheduler.refresh()
    return jsonify({"success": True})

@app.route('/api/tasks/delete', methods=['POST'])
def api_tasks_delete():
    data = request.json
    task_id = data.get("id")
    if not task_id:
        return jsonify({"success": False, "error": "缺少任务ID"}), 400
    
    tasks = task_recorder.get("tasks") or []
    tasks = [t for t in tasks if t.get("id") != task_id]
    task_recorder.set("tasks", tasks)
    scheduler.refresh()
    return jsonify({"success": True})

@app.route('/api/tasks/batch-delete', methods=['POST'])
def api_tasks_batch_delete():
    data = request.json
    ids = data.get("ids", [])
    if not ids:
        return jsonify({"success": False, "error": "缺少任务ID列表"}), 400
    
    tasks = task_recorder.get("tasks") or []
    tasks = [t for t in tasks if t.get("id") not in ids]
    task_recorder.set("tasks", tasks)
    scheduler.refresh()
    return jsonify({"success": True})

@app.route('/api/tasks/toggle', methods=['POST'])
def api_tasks_toggle():
    data = request.json
    task_id = data.get("id")
    enabled = data.get("enabled", True)
    if not task_id:
        return jsonify({"success": False, "error": "缺少任务ID"}), 400
    
    tasks = task_recorder.get("tasks") or []
    for t in tasks:
        if t.get("id") == task_id:
            t["enabled"] = enabled
            break
    else:
        return jsonify({"success": False, "error": "未找到任务"}), 404
    
    task_recorder.set("tasks", tasks)
    scheduler.refresh()
    return jsonify({"success": True})

@app.route('/api/tasks/count', methods=['GET'])
def api_tasks_count():
    tasks = task_recorder.get("tasks") or []
    enabled_count = sum(1 for t in tasks if t.get("enabled", True))
    return jsonify({
        "total": len(tasks),
        "enabled": enabled_count
    })

# === 定时任务执行相关 ===

@app.route('/api/tasks/current')
def api_tasks_current():
    current = scheduler.get_current()
    return jsonify({"current": current})

@app.route('/api/tasks/preview')
def api_tasks_preview():
    preview = scheduler.get_preview()
    return jsonify(preview)

@app.route('/api/tasks/stop-current', methods=['POST'])
def api_tasks_stop_current():
    if scheduler.stop_current():
        return jsonify({"success": True})
    return jsonify({"success": False, "error": "没有正在执行的任务"})

@app.route('/api/tasks/refresh', methods=['POST'])
def api_tasks_refresh():
    scheduler.refresh()
    return jsonify({"success": True})

# === 面板相关信息 ===
@app.route('/api/status', methods=['GET'])
def api_status():
    """获取播放器状态（高频轮询）"""
    status = player_state.get_status()
    status["timestamp"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    
    return jsonify({
        "play": status
    })

@app.route('/api/history', methods=['GET'])
def api_history():
    """获取历史记录（低频轮询）"""
    all_data = player_state.recorder.get_all()
    
    # 所有历史记录
    all_history = []
    for key, value in all_data.items():
        if key == "tasks":
            continue
        if isinstance(value, dict) and "url" in value and "position_ms" in value and "duration_ms" in value:
            all_history.append({
                "folder_key": key,
                "url": value.get("url", ""),
                "position_ms": value.get("position_ms", 0),
                "duration_ms": value.get("duration_ms", 0),
                "timestamp": value.get("timestamp", "")
            })
    
    # 按时间戳排序
    all_history.sort(key=lambda x: x.get("timestamp", ""), reverse=True)
    
    # 最近10条
    recent = all_history[:10]
    
    return jsonify({
        "total": len(all_history),
        "recent": recent
    })

@app.route('/api/device-info', methods=['GET'])
def api_device_info():
    """获取LinkPlay设备基本信息"""
    
    if not player_state or not player_state.controller :
        return jsonify({"error": "未连接任何设备"}), 400
    
    try:
        device_info = player_state.controller.get_device_info()
        return jsonify(device_info)
    except Exception as e:
        return jsonify({"error": f"获取设备信息失败: {str(e)}"}), 502


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True, use_reloader=False)