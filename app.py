import os
import json
import time
import random
import shutil
import logging
import tempfile
from io import BytesIO
from pathlib import Path
from datetime import datetime
from threading import Thread
import requests

from flask import Flask, request, jsonify, render_template, send_from_directory, Response, stream_with_context
from flask_cors import CORS

from player import LinkPlayController, PlayerRouter, PlayerRecorder, PlayerState
from json_recorder import JsonRecorder
from task_scheduler import TaskScheduler

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s', force=True)
logger = logging.getLogger(__name__)

app = Flask(__name__, template_folder='templates')
CORS(app, supports_credentials=True, max_age=86400)

# Jinja2 分隔符，避免与 Vue 冲突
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
    "audio_local_path": str(BASE_DIR / "audio"),
    "audio_storages": [],
}

AUDIO_EXTS = {'.mp3', '.wav', '.m4a', '.flac', '.ogg', '.aac', '.wma'}
TEXT_EXTS = {'.txt', '.md', '.json', '.xml', '.csv', '.log', '.html', '.css', '.js',
             '.py', '.java', '.c', '.cpp', '.yaml', '.yml', '.ini', '.conf', '.sh', '.bat'}
LIST_CACHE_TTL = 120
_list_cache = {}


def load_config():
    if not CONFIG_PATH.exists():
        save_config(DEFAULT_CONFIG.copy())
        return DEFAULT_CONFIG.copy()
    with open(CONFIG_PATH, 'r', encoding='utf-8') as f:
        config = json.load(f)
    merged = DEFAULT_CONFIG.copy()
    merged.update(config)
    return merged

def save_config(config):
    if "audio_storages" not in config:
        config["audio_storages"] = []
    if not config.get("audio_local_path"):
        config["audio_local_path"] = str(BASE_DIR / "audio")
    with open(CONFIG_PATH, 'w', encoding='utf-8') as f:
        json.dump(config, f, ensure_ascii=False, indent=2)
    return True

def get_default_audio_base():
    cfg = load_config()
    return Path(cfg.get("audio_local_path") or (BASE_DIR / "audio"))


# ========== 统一 Source 层 ==========

def get_source_list():
    cfg = load_config()
    result = [{
        'source': 'local',
        'type': 'local',
        'name': 'local',
        'display': '主目录（本地）',
        'path': cfg.get('audio_local_path', ''),
    }]
    for s in cfg.get('audio_storages', []):
        if s.get('type') != 'minio':
            continue
        name = s.get('name') or 'minio'
        bucket = s.get('bucket') or 'audio'
        path = s.get('path') or ''
        result.append({
            'source': f'minio:{name}',
            'type': 'minio',
            'name': name,
            'display': f"{s.get('endpoint')}/{bucket}" + (f"/{path}" if path else ''),
        })
    return result

def resolve_source(source):
    cfg = load_config()
    source = (source or 'local').strip()

    if source in ('local', 'main', ''):
        return 'local', Path(cfg.get('audio_local_path') or (BASE_DIR / 'audio'))

    if source.startswith('minio:'):
        name = source.split(':', 1)[1]
        for s in cfg.get('audio_storages', []):
            if s.get('type') == 'minio' and (s.get('name') == name):
                return 'minio', s
        raise ValueError(f'未知 MinIO 源: {name}')

    raise ValueError(f'未知存储源: {source}')

def make_folder_key(source, folder=''):
    source = source or 'local'
    folder = (folder or '').strip().strip('/')
    if source in ('local', 'main', ''):
        base = get_default_audio_base()
        target = (base / folder).resolve() if folder else base.resolve()
        return str(target)
    return f"{source}:{folder}"

def make_minio_client(s):
    from minio import Minio
    endpoint = (s.get('endpoint') or '').replace('http://', '').replace('https://', '').rstrip('/')
    client = Minio(
        endpoint,
        access_key=s.get('access_key', ''),
        secret_key=s.get('secret_key', ''),
        secure=bool(s.get('use_ssl', False))
    )
    bucket = (s.get('bucket') or 'audio').strip() or 'audio'
    return client, bucket

def minio_object_name(s, path='', name=''):
    base_prefix = (s.get('path') or '').strip().strip('/')
    parts = [p for p in [base_prefix, (path or '').strip().strip('/'), (name or '').strip().strip('/')] if p]
    return '/'.join(parts)

def media_url(source, obj_path):
    source = source or 'local'
    obj_path = (obj_path or '').lstrip('/')
    if source == 'local':
        return f'/media/local/{obj_path}'
    if source.startswith('minio:'):
        name = source.split(':', 1)[1]
        return f'/media/minio/{name}/{obj_path}'
    return f'/media/{source}/{obj_path}'

def parse_media_url(url):
    if not url:
        return 'local', ''
    path = url.split('?', 1)[0]
    if '://' in path:
        rest = path.split('://', 1)[1]
        path = '/' + rest.split('/', 1)[1] if '/' in rest else '/'
    if path.startswith('/media/local/'):
        return 'local', path[len('/media/local/'):]
    if path.startswith('/media/minio/'):
        rest = path[len('/media/minio/'):]
        if '/' in rest:
            name, obj = rest.split('/', 1)
            return f'minio:{name}', obj
        return f'minio:{rest}', ''
    if path.startswith('/audio/'):
        return 'local', path[len('/audio/'):]
    if path.startswith('/minio/'):
        rest = path[len('/minio/'):]
        if '/' in rest:
            name, obj = rest.split('/', 1)
            return f'minio:{name}', obj
    return 'local', path.lstrip('/')

def list_source_files(source, folder='', use_cache=True):
    source = source or 'local'
    folder = (folder or '').strip().strip('/')
    cache_key = (source, folder)
    now = time.time()

    if use_cache and cache_key in _list_cache:
        item = _list_cache[cache_key]
        if now - item['ts'] < LIST_CACHE_TTL:
            return item['files']

    stype, payload = resolve_source(source)
    files = []

    if stype == 'local':
        base = Path(payload)
        target = base / folder if folder else base
        if target.exists() and target.is_dir():
            for f in sorted(target.iterdir(), key=lambda x: x.name.lower()):
                if f.is_file() and f.suffix.lower() in AUDIO_EXTS:
                    rel = (Path(folder) / f.name).as_posix() if folder else f.name
                    files.append({
                        'name': f.name,
                        'obj_path': rel,
                        'size': f.stat().st_size,
                        'url': media_url('local', rel),
                    })
    else:
        s = payload
        client, bucket = make_minio_client(s)
        base_prefix = (s.get('path') or '').strip().strip('/')
        prefix = f"{base_prefix}/{folder}".strip('/') if folder else base_prefix
        prefix_norm = prefix.rstrip('/') + '/' if prefix else ''
        if client.bucket_exists(bucket):
            for obj in client.list_objects(bucket, prefix=prefix_norm, recursive=True):
                if not obj.is_dir and Path(obj.object_name).suffix.lower() in AUDIO_EXTS:
                    rel = obj.object_name[len(base_prefix):].lstrip('/') if base_prefix else obj.object_name
                    files.append({
                        'name': obj.object_name.split('/')[-1],
                        'obj_path': rel,
                        'size': obj.size,
                        'url': media_url(source, obj.object_name),
                    })

    files.sort(key=lambda x: x['name'].lower())
    _list_cache[cache_key] = {'ts': now, 'files': files}
    return files


# ========== 播放器初始化 ==========

def init_player_components():
    config = load_config()
    audio_base = get_default_audio_base()
    router = PlayerRouter(
        audio_base_path=str(audio_base),
        local_ip=config.get("local_ip", ""),
        local_port=config.get("local_port", 8080),
        source_lister=list_source_files,
        folder_key_func=make_folder_key,
    )
    recorder = PlayerRecorder(PROGRESS_PATH)
    controller = LinkPlayController(config)
    state = PlayerState(controller=controller, router=router, recorder=recorder)
    state.start()
    return state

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
    config = load_config()
    return render_template('files.html', audio_path=config["audio_local_path"], config=config)

@app.route('/tasks')
def tasks_page():
    progress = player_state.recorder.get_all()
    tasks = progress.get("tasks", [])
    if not isinstance(tasks, list):
        tasks = []
    return render_template('tasks.html', tasks=tasks, config=load_config())

@app.route('/config')
def config_page():
    return render_template('config.html', config=load_config())


# ========== Swagger / OpenAPI ==========

@app.route('/openapi.json')
def openapi_spec():
    spec_path = BASE_DIR / 'static' / 'openapi.json'
    if not spec_path.exists():
        return jsonify({'error': 'openapi.json not found'}), 404
    return send_from_directory(spec_path.parent, spec_path.name)

@app.route('/docs')
def docs_page():
    return send_from_directory(BASE_DIR / 'static', 'docs.html')


# ========== 统一媒体代理 ==========

@app.route('/media/local/<path:filename>')
def serve_local_media(filename):
    base = get_default_audio_base()
    if not (base / filename).exists():
        return jsonify({'error': 'File not found'}), 404
    return send_from_directory(base, filename)

@app.route('/media/minio/<storage_name>/<path:object_name>')
def serve_minio_media(storage_name, object_name):
    source = f'minio:{storage_name}'
    try:
        _, s = resolve_source(source)
    except ValueError as e:
        return jsonify({'error': str(e)}), 404
    try:
        client, bucket = make_minio_client(s)
        resp = client.get_object(bucket, object_name)

        def generate():
            try:
                for chunk in resp.stream(64 * 1024):
                    yield chunk
            finally:
                resp.close()
                resp.release_conn()

        content_type = resp.headers.get('Content-Type') or 'application/octet-stream'
        return Response(stream_with_context(generate()), content_type=content_type)
    except Exception as e:
        logger.error(f'MinIO 媒体代理失败: {e}', exc_info=True)
        return jsonify({'error': str(e)}), 502

@app.route('/audio/<path:filename>')
def serve_audio_legacy(filename):
    return serve_local_media(filename)

@app.route('/minio/<storage_name>/<path:object_name>')
def serve_minio_legacy(storage_name, object_name):
    return serve_minio_media(storage_name, object_name)

@app.route('/static/<path:filename>')
def serve_static(filename):
    return send_from_directory(os.path.join(os.path.dirname(__file__), 'static'), filename)


# ========== 配置 API ==========

@app.route('/api/config', methods=['GET', 'POST'])
def api_config():
    if request.method == 'POST':
        data = request.json or {}
        old = load_config() or {}

        use_https = data.get('use_https', False)
        if isinstance(use_https, str):
            use_https = use_https.lower() in ('true', '1', 'yes')
        else:
            use_https = bool(use_https)

        audio_local_path = (data.get('audio_local_path')
                            or old.get('audio_local_path')
                            or str(BASE_DIR / 'audio')).strip()
        if not audio_local_path:
            return jsonify({'success': False, 'error': '主音频目录不能为空'}), 400

        raw_storages = data.get('audio_storages') or []
        audio_storages = []
        used_names = set()
        for i, s in enumerate(raw_storages):
            if not isinstance(s, dict) or s.get('type', 'minio') != 'minio':
                continue
            endpoint = (s.get('endpoint') or '').strip()
            access_key = (s.get('access_key') or '').strip()
            secret_key = (s.get('secret_key') or '').strip()
            if not endpoint or not access_key:
                continue
            name = (s.get('name') or f'minio_{i}').strip()
            while name in used_names:
                name = f'{name}_{i}'
            used_names.add(name)
            audio_storages.append({
                'name': name,
                'type': 'minio',
                'endpoint': endpoint,
                'access_key': access_key,
                'secret_key': secret_key,
                'bucket': (s.get('bucket') or 'audio').strip() or 'audio',
                'use_ssl': bool(s.get('use_ssl', False)),
                'public_url': s.get('public_url') or '',
                'path': (s.get('path') or '').strip(),
            })

        new_config = dict(old)
        new_config.update({
            'linkplay_ip': data.get('linkplay_ip', old.get('linkplay_ip', '')),
            'linkplay_port': int(data.get('linkplay_port', old.get('linkplay_port', 80)) or 80),
            'volume': int(data.get('volume', old.get('volume', 70)) or 70),
            'local_ip': data.get('local_ip', old.get('local_ip', '')),
            'local_port': int(data.get('local_port', old.get('local_port', 8080)) or 8080),
            'use_https': use_https,
            'audio_local_path': audio_local_path,
            'audio_storages': audio_storages,
        })

        if save_config(new_config):
            _list_cache.clear()
            try:
                if player_state and player_state.controller:
                    player_state.controller.update_config(
                        ip=new_config['linkplay_ip'],
                        port=new_config['linkplay_port'],
                        volume=new_config['volume']
                    )
                if player_state and player_state.router:
                    player_state.router.audio_base = Path(new_config['audio_local_path']).resolve()
                    player_state.router.local_ip = new_config.get('local_ip', '')
                    player_state.router.local_port = new_config.get('local_port', 8080)
                    player_state.router.base_url = f"http://{player_state.router.local_ip}:{player_state.router.local_port}/media/local/"
            except Exception as e:
                logger.warning(f'配置热更新失败: {e}')
            return jsonify({'success': True})
        return jsonify({'success': False, 'error': '保存失败'}), 400

    return jsonify(load_config())

@app.route('/api/storages', methods=['GET'])
def api_storages():
    return jsonify({'storages': get_source_list()})

@app.route('/api/test-minio', methods=['POST'])
def api_test_minio():
    data = request.json or {}
    endpoint = (data.get("endpoint") or "").strip().replace('http://', '').replace('https://', '').rstrip('/')
    access_key = data.get("access_key", "")
    secret_key = data.get("secret_key", "")
    bucket = (data.get("bucket") or "audio").strip() or "audio"
    use_ssl = bool(data.get("use_ssl", False))
    if not endpoint:
        return jsonify({"success": False, "error": "请提供 MinIO 端点"}), 400
    try:
        from minio import Minio
        from minio.error import S3Error
    except ImportError as e:
        return jsonify({"success": False, "error": f"MinIO SDK 导入失败: {e}"}), 500
    try:
        c = Minio(endpoint, access_key=access_key, secret_key=secret_key, secure=use_ssl)
        if not c.bucket_exists(bucket):
            return jsonify({"success": False, "error": f"Bucket '{bucket}' 不存在"}), 400
        list(c.list_objects(bucket, recursive=False))
        return jsonify({"success": True, "msg": "MinIO 连接成功"})
    except S3Error as e:
        return jsonify({"success": False, "error": f"MinIO 错误: {e.code} - {e.message}"}), 500
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500

@app.route('/api/browse-storage', methods=['POST'])
def api_browse_storage():
    data = request.json or {}
    stype = data.get('type', 'local')
    audio_only = bool(data.get('audio_only', False))
    limit = int(data.get('limit', 500) or 500)
    files, dirs = [], []

    try:
        if stype == 'local':
            path = (data.get('path') or '').strip()
            if not path or not os.path.isdir(path):
                return jsonify({'success': False, 'error': f'目录不存在: {path}'}), 400
            for item in sorted(Path(path).iterdir(), key=lambda x: (not x.is_dir(), x.name.lower())):
                if item.is_dir():
                    dirs.append({'name': item.name, 'rel': item.name, 'full_path': str(item)})
                else:
                    if audio_only and item.suffix.lower() not in AUDIO_EXTS:
                        continue
                    files.append({'name': item.name, 'rel': item.name, 'full_path': str(item), 'size': item.stat().st_size})
                if len(files) >= limit:
                    break

        elif stype == 'minio':
            from minio import Minio
            endpoint = (data.get('endpoint') or '').strip().replace('http://', '').replace('https://', '').rstrip('/')
            bucket = (data.get('bucket') or 'audio').strip() or 'audio'
            prefix = (data.get('path') or '').strip().strip('/')
            use_ssl = bool(data.get('use_ssl', False))
            if not endpoint:
                return jsonify({'success': False, 'error': '请提供 MinIO 端点'}), 400
            c = Minio(endpoint, access_key=data.get('access_key', ''), secret_key=data.get('secret_key', ''), secure=use_ssl)
            if not c.bucket_exists(bucket):
                return jsonify({'success': False, 'error': f"Bucket '{bucket}' 不存在"}), 400
            prefix_norm = prefix.rstrip('/') + '/' if prefix else ''
            for obj in c.list_objects(bucket, prefix=prefix_norm, recursive=False):
                name = obj.object_name[len(prefix_norm):] if prefix_norm else obj.object_name
                if not name:
                    continue
                if obj.is_dir:
                    dirs.append({'name': name.rstrip('/'), 'rel': obj.object_name.rstrip('/'), 'full_path': obj.object_name})
                else:
                    if audio_only and Path(obj.object_name).suffix.lower() not in AUDIO_EXTS:
                        continue
                    files.append({'name': name.split('/')[-1], 'rel': obj.object_name,
                                  'full_path': f'{bucket}/{obj.object_name}', 'size': obj.size})
                if len(files) >= limit:
                    break
        else:
            return jsonify({'success': False, 'error': f'未知存储类型: {stype}'}), 400

        return jsonify({'success': True, 'files': files, 'dirs': dirs, 'count': len(files)})
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)}), 500

@app.route('/api/browse-audio-folders', methods=['GET'])
def api_browse_audio_folders():
    try:
        base = get_default_audio_base()
        folders = []
        if base.exists():
            for item in sorted(base.iterdir()):
                if item.is_dir():
                    cnt = sum(len(list(item.glob(f'*{ext}'))) for ext in AUDIO_EXTS)
                    folders.append({'name': item.name, 'path': str(item), 'file_count': cnt})
        return jsonify({'success': True, 'folders': folders})
    except Exception as e:
        return jsonify({'success': False, 'error': str(e)})

@app.route('/api/folders', methods=['GET'])
def api_folders_alias():
    return api_browse_audio_folders()


# ========== 文件管理（本地 + MinIO 增删改查） ==========

@app.route('/api/files', methods=['GET', 'POST', 'DELETE'])
def api_files():
    if request.method == 'GET':
        source = request.args.get('source', 'local') or 'local'
        path = request.args.get('path', '')
        page = int(request.args.get('page', 1))
        page_size = int(request.args.get('page_size', 20))

        try:
            stype, payload = resolve_source(source)
        except ValueError as e:
            return jsonify({'error': str(e)}), 400

        if stype == 'local':
            base = Path(payload)
            target = base / path if path else base
            if not target.exists() or not target.is_dir():
                return jsonify({'error': '目录不存在'}), 404
            all_items = sorted(target.iterdir(), key=lambda x: (not x.is_dir(), x.name.lower()))
            items = []
            for item in all_items:
                stat = item.stat()
                suffix = item.suffix.lower() if not item.is_dir() else ''
                is_audio = suffix in AUDIO_EXTS
                entry = {
                    'name': item.name,
                    'type': 'folder' if item.is_dir() else ('audio' if is_audio else 'other'),
                    'size': stat.st_size if not item.is_dir() else 0,
                    'suffix': suffix,
                    'modified_time': time.strftime('%Y-%m-%d %H:%M', time.localtime(stat.st_mtime)),
                    'url': '', 'folder_path': '', 'full_path': '', 'source': 'local',
                }
                if item.is_dir():
                    entry['folder_path'] = (Path(path) / item.name).as_posix() if path else item.name
                    entry['full_path'] = entry['folder_path']
                else:
                    rel = (Path(path) / item.name).as_posix() if path else item.name
                    entry['full_path'] = rel
                    entry['folder_path'] = (Path(path).as_posix() if path else '')
                    entry['url'] = media_url('local', rel)
                items.append(entry)
            total = len(items)
            start = (page - 1) * page_size
            return jsonify({'items': items[start:start + page_size], 'total': total,
                            'page': page, 'page_size': page_size,
                            'current_path': path, 'source': 'local'})

        s = payload
        storage_name = source.split(':', 1)[1]
        base_prefix = (s.get('path') or '').strip().strip('/')
        prefix = f"{base_prefix}/{path}".strip('/') if path else base_prefix
        prefix_norm = prefix.rstrip('/') + '/' if prefix else ''
        client, bucket = make_minio_client(s)
        if not client.bucket_exists(bucket):
            return jsonify({'error': f"Bucket '{bucket}' 不存在"}), 404

        entries = []
        for obj in client.list_objects(bucket, prefix=prefix_norm, recursive=False):
            name = obj.object_name[len(prefix_norm):] if prefix_norm else obj.object_name
            if not name:
                continue
            if obj.is_dir:
                child = (Path(path) / name.rstrip('/')).as_posix() if path else name.rstrip('/')
                entries.append({
                    'name': name.rstrip('/'), 'type': 'folder', 'size': 0, 'suffix': '',
                    'modified_time': obj.last_modified.strftime('%Y-%m-%d %H:%M') if obj.last_modified else '',
                    'folder_path': child, 'full_path': child, 'url': '', 'source': source,
                })
            else:
                suffix = Path(obj.object_name).suffix.lower()
                is_audio = suffix in AUDIO_EXTS
                rel = obj.object_name[len(base_prefix):].lstrip('/') if base_prefix else obj.object_name
                entries.append({
                    'name': name.split('/')[-1],
                    'type': 'audio' if is_audio else 'other',
                    'size': obj.size,
                    'suffix': suffix,
                    'modified_time': obj.last_modified.strftime('%Y-%m-%d %H:%M') if obj.last_modified else '',
                    'folder_path': path,
                    'full_path': rel,
                    'url': media_url(source, obj.object_name),
                    'source': source,
                })
        entries.sort(key=lambda x: (x['type'] != 'folder', x['name'].lower()))
        total = len(entries)
        start = (page - 1) * page_size
        return jsonify({'items': entries[start:start + page_size], 'total': total,
                        'page': page, 'page_size': page_size,
                        'current_path': path, 'source': source})

    if request.method == 'POST':
        source = request.form.get('source', 'local') or 'local'
        path = request.form.get('path', '')
        if 'file' not in request.files:
            return jsonify({"success": False, "error": "没有选择文件"})
        file = request.files['file']
        if file.filename == '':
            return jsonify({"success": False, "error": "文件名为空"})

        try:
            stype, payload = resolve_source(source)
        except ValueError as e:
            return jsonify({'success': False, 'error': str(e)}), 400

        filename = file.filename.replace('\\', '/')
        sub_path = ''
        if '/' in filename:
            sub_path, filename = filename.rsplit('/', 1)

        if stype == 'local':
            base = Path(payload)
            save_dir = base / path / sub_path if sub_path else (base / path if path else base)
            save_dir.mkdir(parents=True, exist_ok=True)
            save_path = save_dir / filename
            c = 1
            while save_path.exists():
                save_path = save_dir / f"{Path(filename).stem}_{c}{Path(filename).suffix}"
                c += 1
            try:
                file.save(str(save_path))
                _list_cache.clear()
                return jsonify({"success": True, "msg": f"{filename} 上传成功"})
            except Exception as e:
                return jsonify({"success": False, "error": str(e)})

        s = payload
        client, bucket = make_minio_client(s)
        obj_rel = '/'.join([p for p in [path, sub_path, filename] if p])
        obj_name = minio_object_name(s, obj_rel)
        tmp_path = None
        try:
            with tempfile.NamedTemporaryFile(delete=False) as tmp:
                file.save(tmp.name)
                tmp_path = tmp.name
            client.fput_object(
                bucket, obj_name, tmp_path,
                content_type=file.mimetype or 'application/octet-stream'
            )
            _list_cache.clear()
            return jsonify({"success": True, "msg": f"{filename} 上传成功"})
        except Exception as e:
            logger.error(f'MinIO 上传失败: {e}', exc_info=True)
            return jsonify({"success": False, "error": str(e)}), 500
        finally:
            if tmp_path:
                try:
                    os.unlink(tmp_path)
                except Exception:
                    pass

    data = request.get_json() or {}
    source = data.get('source', 'local') or 'local'
    path = data.get("path", "")
    name = data.get("name", "").strip()
    if not name:
        return jsonify({"success": False, "error": "文件名不能为空"})

    try:
        stype, payload = resolve_source(source)
    except ValueError as e:
        return jsonify({'success': False, 'error': str(e)}), 400

    if stype == 'local':
        base = Path(payload)
        target = base / path / name if path else base / name
        if not target.exists():
            return jsonify({"success": False, "error": "文件不存在"})
        try:
            target.unlink()
            _list_cache.clear()
            return jsonify({"success": True, "msg": f"{name} 已删除"})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)})

    s = payload
    client, bucket = make_minio_client(s)
    obj_name = minio_object_name(s, path, name)
    try:
        client.remove_object(bucket, obj_name)
        _list_cache.clear()
        return jsonify({"success": True, "msg": f"{name} 已删除"})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500

@app.route('/api/files/search', methods=['GET'])
def api_files_search():
    source = request.args.get('source', 'local') or 'local'
    keyword = request.args.get('q', '').strip()
    page = int(request.args.get('page', 1))
    page_size = int(request.args.get('page_size', 50))
    if not keyword:
        return jsonify({'results': [], 'total': 0, 'page': 1, 'page_size': page_size})
    try:
        stype, payload = resolve_source(source)
    except ValueError as e:
        return jsonify({'error': str(e)}), 400

    results = []
    if stype == 'local':
        base = Path(payload)
        for p in base.rglob('*'):
            if keyword.lower() in p.name.lower():
                rel = p.relative_to(base)
                suffix = p.suffix.lower() if not p.is_dir() else ''
                is_audio = suffix in AUDIO_EXTS
                parent = rel.parent.as_posix() if rel.parent.as_posix() != '.' else ''
                results.append({
                    'name': p.name,
                    'type': 'folder' if p.is_dir() else ('audio' if is_audio else 'other'),
                    'size': p.stat().st_size if not p.is_dir() else 0,
                    'suffix': suffix,
                    'modified_time': time.strftime('%Y-%m-%d %H:%M', time.localtime(p.stat().st_mtime)),
                    'path': parent, 'full_path': rel.as_posix(),
                    'url': media_url('local', rel.as_posix()) if not p.is_dir() else '',
                    'folder_path': parent, 'source': 'local',
                })
    else:
        s = payload
        base_prefix = (s.get('path') or '').strip().strip('/')
        client, bucket = make_minio_client(s)
        prefix = base_prefix.rstrip('/') + '/' if base_prefix else ''
        for obj in client.list_objects(bucket, prefix=prefix, recursive=True):
            if keyword.lower() in obj.object_name.lower():
                suffix = Path(obj.object_name).suffix.lower()
                is_audio = suffix in AUDIO_EXTS
                rel = obj.object_name[len(base_prefix):].lstrip('/') if base_prefix else obj.object_name
                parent = '/'.join(rel.split('/')[:-1])
                results.append({
                    'name': obj.object_name.split('/')[-1],
                    'type': 'audio' if is_audio else 'other',
                    'size': obj.size, 'suffix': suffix,
                    'modified_time': obj.last_modified.strftime('%Y-%m-%d %H:%M') if obj.last_modified else '',
                    'path': parent, 'full_path': rel,
                    'url': media_url(source, obj.object_name),
                    'folder_path': parent, 'source': source,
                })
    results.sort(key=lambda x: (x['type'] != 'folder', x['name'].lower()))
    start = (page - 1) * page_size
    return jsonify({'results': results[start:start + page_size], 'total': len(results),
                    'page': page, 'page_size': page_size})

@app.route('/api/files/copy', methods=['POST'])
def api_files_copy():
    data = request.json or {}
    source = data.get('source', 'local') or 'local'
    sources = data.get("sources", [])
    target = data.get("target", "")
    if not sources:
        return jsonify({"success": False, "error": "缺少源文件列表"}), 400
    try:
        stype, payload = resolve_source(source)
    except ValueError as e:
        return jsonify({'success': False, 'error': str(e)}), 400

    results, ok, fail = [], 0, 0
    if stype == 'local':
        base = Path(payload)
        for src in sources:
            sp = base / src
            dst = base / target / sp.name if target else base / sp.name
            r = {"src": src, "dst": str(dst.relative_to(base)), "success": False, "error": None}
            if not sp.exists():
                r["error"] = f"源路径不存在: {src}"
            elif dst.exists():
                r["error"] = f"目标已存在: {sp.name}"
            else:
                try:
                    if sp.is_dir():
                        shutil.copytree(sp, dst)
                    else:
                        shutil.copy2(sp, dst)
                    r["success"] = True
                    ok += 1
                except Exception as e:
                    r["error"] = str(e)
                    fail += 1
            results.append(r)
    else:
        from minio.commonconfig import CopySource
        s = payload
        client, bucket = make_minio_client(s)
        for src in sources:
            src_obj = minio_object_name(s, src)
            src_name = src.split('/')[-1]
            dst_obj = minio_object_name(s, target, src_name)
            r = {"src": src, "dst": (Path(target) / src_name).as_posix() if target else src_name,
                 "success": False, "error": None}
            try:
                client.copy_object(bucket, dst_obj, CopySource(bucket, src_obj))
                r["success"] = True
                ok += 1
            except Exception as e:
                r["error"] = str(e)
                fail += 1
            results.append(r)
    _list_cache.clear()
    return jsonify({"success": True, "results": results, "success_count": ok, "fail_count": fail})

@app.route('/api/files/move', methods=['POST'])
def api_files_move():
    data = request.json or {}
    source = data.get('source', 'local') or 'local'
    sources = data.get("sources", [])
    target = data.get("target", "")
    if not sources:
        return jsonify({"success": False, "error": "缺少源文件列表"}), 400
    try:
        stype, payload = resolve_source(source)
    except ValueError as e:
        return jsonify({'success': False, 'error': str(e)}), 400

    results, ok, fail = [], 0, 0
    if stype == 'local':
        base = Path(payload)
        for src in sources:
            sp = base / src
            dst = base / target / sp.name if target else base / sp.name
            r = {"src": src, "dst": str(dst.relative_to(base)), "success": False, "error": None}
            if not sp.exists():
                r["error"] = f"源路径不存在: {src}"
            elif dst.exists():
                r["error"] = f"目标已存在: {sp.name}"
            else:
                try:
                    shutil.move(str(sp), str(dst))
                    r["success"] = True
                    ok += 1
                except Exception as e:
                    r["error"] = str(e)
                    fail += 1
            results.append(r)
    else:
        from minio.commonconfig import CopySource
        s = payload
        client, bucket = make_minio_client(s)
        for src in sources:
            src_obj = minio_object_name(s, src)
            src_name = src.split('/')[-1]
            dst_obj = minio_object_name(s, target, src_name)
            r = {"src": src, "dst": (Path(target) / src_name).as_posix() if target else src_name,
                 "success": False, "error": None}
            try:
                client.copy_object(bucket, dst_obj, CopySource(bucket, src_obj))
                client.remove_object(bucket, src_obj)
                r["success"] = True
                ok += 1
            except Exception as e:
                r["error"] = str(e)
                fail += 1
            results.append(r)
    _list_cache.clear()
    return jsonify({"success": True, "results": results, "success_count": ok, "fail_count": fail})


@app.route('/api/directory', methods=['POST', 'DELETE'])
def api_directory():
    data = request.get_json() or {}
    source = data.get('source', 'local') or 'local'
    path = data.get("path", "")
    name = data.get("name", "").strip()
    if not name:
        return jsonify({"success": False, "error": "名称不能为空"})
    try:
        stype, payload = resolve_source(source)
    except ValueError as e:
        return jsonify({'success': False, 'error': str(e)}), 400

    if stype == 'local':
        base = Path(payload)
        target = base / path / name if path else base / name
        if request.method == 'POST':
            try:
                target.mkdir(parents=True, exist_ok=True)
                _list_cache.clear()
                return jsonify({"success": True, "msg": f"文件夹 {name} 创建成功"})
            except Exception as e:
                return jsonify({"success": False, "error": str(e)})
        if not target.exists():
            return jsonify({"success": False, "error": "文件夹不存在"})
        try:
            shutil.rmtree(target)
            _list_cache.clear()
            return jsonify({"success": True, "msg": f"文件夹 {name} 已删除"})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)})

    s = payload
    client, bucket = make_minio_client(s)
    prefix = minio_object_name(s, path, name)
    if request.method == 'POST':
        try:
            client.put_object(bucket, prefix.rstrip('/') + '/', data=BytesIO(b''), length=0)
            _list_cache.clear()
            return jsonify({"success": True, "msg": f"文件夹 {name} 创建成功"})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    try:
        prefix_norm = prefix.rstrip('/') + '/'
        objs = list(client.list_objects(bucket, prefix=prefix_norm, recursive=True))
        count = len(objs)
        for o in objs:
            client.remove_object(bucket, o.object_name)
        _list_cache.clear()
        return jsonify({"success": True, "msg": f"文件夹 {name} 已删除（{count} 个对象）"})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500

@app.route('/api/rename', methods=['POST'])
def api_rename():
    data = request.json or {}
    source = data.get('source', 'local') or 'local'
    path = data.get("path", "")
    old_name = data.get("old_name")
    new_name = data.get("new_name")
    if not old_name or not new_name:
        return jsonify({"success": False, "error": "缺少参数"}), 400
    try:
        stype, payload = resolve_source(source)
    except ValueError as e:
        return jsonify({'success': False, 'error': str(e)}), 400

    if stype == 'local':
        base = Path(payload)
        src = base / path / old_name if path else base / old_name
        dst = base / path / new_name if path else base / new_name
        if not src.exists():
            return jsonify({"success": False, "error": f"源文件不存在: {old_name}"}), 404
        if dst.exists():
            return jsonify({"success": False, "error": f"目标名称已存在: {new_name}"}), 409
        try:
            src.rename(dst)
            _list_cache.clear()
            return jsonify({"success": True, "msg": f"{old_name} → {new_name}"})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    from minio.commonconfig import CopySource
    s = payload
    client, bucket = make_minio_client(s)
    old_obj = minio_object_name(s, path, old_name)
    new_obj = minio_object_name(s, path, new_name)
    try:
        old_prefix = old_obj.rstrip('/') + '/'
        objs = list(client.list_objects(bucket, prefix=old_prefix, recursive=True))
        if objs:
            if len(objs) > 200:
                return jsonify({"success": False, "error": "远程目录对象过多（>200），暂不支持重命名"}), 400
            for o in objs:
                suffix = o.object_name[len(old_prefix):]
                dst_key = new_obj.rstrip('/') + '/' + suffix
                client.copy_object(bucket, dst_key, CopySource(bucket, o.object_name))
            for o in objs:
                client.remove_object(bucket, o.object_name)
            _list_cache.clear()
            return jsonify({"success": True, "msg": f"{old_name} → {new_name}（{len(objs)} 个对象）"})
        client.copy_object(bucket, new_obj, CopySource(bucket, old_obj))
        client.remove_object(bucket, old_obj)
        _list_cache.clear()
        return jsonify({"success": True, "msg": f"{old_name} → {new_name}"})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500

@app.route('/api/files/read', methods=['POST'])
def api_files_read():
    data = request.json or {}
    source = data.get('source', 'local') or 'local'
    path = data.get('path', '')
    if not path:
        return jsonify({"success": False, "error": "缺少路径"}), 400
    try:
        stype, payload = resolve_source(source)
    except ValueError as e:
        return jsonify({'success': False, 'error': str(e)}), 400

    if stype == 'local':
        base = Path(payload)
        f = base / path
        if not f.exists() or not f.is_file():
            return jsonify({"success": False, "error": "文件不存在"}), 404
        if f.suffix.lower() not in TEXT_EXTS:
            return jsonify({"success": False, "error": "不支持编辑该类型文件"}), 415
        try:
            return jsonify({"success": True, "content": f.read_text(encoding='utf-8')})
        except UnicodeDecodeError:
            return jsonify({"success": False, "error": "文件不是UTF-8编码"}), 400

    s = payload
    client, bucket = make_minio_client(s)
    obj_name = minio_object_name(s, path)
    if Path(obj_name).suffix.lower() not in TEXT_EXTS:
        return jsonify({"success": False, "error": "不支持编辑该类型文件"}), 415
    try:
        resp = client.get_object(bucket, obj_name)
        try:
            content = resp.read().decode('utf-8')
        finally:
            resp.close()
            resp.release_conn()
        return jsonify({"success": True, "content": content})
    except UnicodeDecodeError:
        return jsonify({"success": False, "error": "文件不是UTF-8编码"}), 400
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 404

@app.route('/api/files/write', methods=['POST'])
def api_files_write():
    data = request.json or {}
    source = data.get('source', 'local') or 'local'
    path = data.get('path', '')
    content = data.get('content', '')
    if not path:
        return jsonify({"success": False, "error": "缺少路径"}), 400
    try:
        stype, payload = resolve_source(source)
    except ValueError as e:
        return jsonify({'success': False, 'error': str(e)}), 400

    if stype == 'local':
        base = Path(payload)
        f = base / path
        if not f.exists() or not f.is_file():
            return jsonify({"success": False, "error": "文件不存在"}), 404
        try:
            f.write_text(content, encoding='utf-8')
            return jsonify({"success": True, "msg": "保存成功"})
        except Exception as e:
            return jsonify({"success": False, "error": str(e)}), 500

    s = payload
    client, bucket = make_minio_client(s)
    obj_name = minio_object_name(s, path)
    raw = content.encode('utf-8')
    try:
        client.put_object(bucket, obj_name, data=BytesIO(raw), length=len(raw),
                          content_type='text/plain; charset=utf-8')
        _list_cache.clear()
        return jsonify({"success": True, "msg": "保存成功"})
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 500


# ========== 播放 API ==========

def _build_full_url(url_path):
    cfg = load_config()
    host = cfg.get('local_ip') or request.host.split(':')[0]
    scheme = 'https' if cfg.get('use_https') else 'http'
    port = cfg.get('local_port', 8080)
    return f"{scheme}://{host}:{port}{url_path}"

@app.route('/api/play', methods=['POST'])
def api_play():
    data = request.json or {}
    source = data.get('source', 'local') or 'local'
    file_param = data.get('file')
    folder = (data.get('folder') or '').strip().strip('/')

    if folder:
        ok, msg = player_state.resume(folder, source=source)
        return jsonify({"success": ok, "msg": msg})

    if file_param:
        if source == 'local':
            base = get_default_audio_base()
            fp = base / file_param
            if not fp.exists() or not fp.is_file():
                return jsonify({"success": False, "error": f"文件不存在: {file_param}"}), 400
            rel = fp.relative_to(base).as_posix()
            url = _build_full_url(media_url('local', rel))
        else:
            url_path = media_url(source, file_param)
            url = _build_full_url(url_path)
        ok, msg = player_state.play_url(url, is_manual=True)
        return jsonify({"success": ok, "msg": msg})

    return jsonify({"success": False, "error": "缺少文件或文件夹参数"}), 400

@app.route('/api/test', methods=['GET', 'POST'])
def api_test():
    if request.method == 'POST':
        data = request.json or {}
        ip = data.get("ip") or data.get("linkplay_ip", "")
        port = data.get("port") or data.get("linkplay_port", 80)
    else:
        cfg = load_config()
        ip = cfg.get("linkplay_ip", "")
        port = cfg.get("linkplay_port", 80)
    if not ip:
        return jsonify({"success": False, "msg": "请先配置设备IP"}), 400
    ctrl = LinkPlayController({"linkplay_ip": ip, "linkplay_port": int(port), "volume": 70})
    if ctrl.is_online():
        return jsonify({"success": True, "msg": f"连接成功 ({ip}:{port})"})
    return jsonify({"success": False, "msg": f"连接失败，请检查 {ip}:{port}"}), 500

@app.route('/api/play-test', methods=['POST'])
def api_play_test():
    base = get_default_audio_base()
    test_file, folder_name = None, ''
    if base.exists():
        root_files = sorted([f for f in base.iterdir() if f.is_file() and f.suffix.lower() in AUDIO_EXTS])
        if root_files:
            test_file = root_files[0]
        else:
            for item in sorted(base.iterdir()):
                if item.is_dir():
                    fs = sorted([f for f in item.iterdir() if f.suffix.lower() in AUDIO_EXTS])
                    if fs:
                        test_file = fs[0]
                        folder_name = item.name
                        break
    if not test_file:
        return jsonify({"success": False, "error": "未找到测试音频文件"}), 400
    ok, msg = player_state.play(folder_name, test_file.name, is_manual=True)
    if not ok:
        return jsonify({"success": False, "error": f"播放失败: {msg}"}), 500

    def auto_stop():
        time.sleep(20)
        player_state.stop(is_manual=False)
    Thread(target=auto_stop, daemon=True).start()
    return jsonify({"success": True, "msg": f"正在播放: {folder_name}/{test_file.name}（20秒后自动停止）",
                    "playing": True, "status": player_state.get_status().get("state", "unknown")})


@app.route('/api/stop', methods=['POST'])
def api_stop():
    ok, msg = player_state.stop(is_manual=True)
    return jsonify({"success": True, "msg": msg}) if ok else (jsonify({"success": False, "error": msg}), 500)

@app.route('/api/resume', methods=['POST'])
def api_resume():
    data = request.json or {}
    url = (data.get("url") or "").strip()
    source = data.get("source", "")

    if not url and not source:
        return jsonify({"success": False, "error": "缺少播放地址"}), 400

    if not source:
        source, _ = parse_media_url(url)

    if url:
        _, folder, _ = player_state.router.parse_url(url)
    else:
        folder = (data.get("folder") or '').strip().strip('/')

    if folder is None:
        return jsonify({"success": False, "error": "无法解析文件夹"}), 400

    ok, msg = player_state.resume(folder, source=source)
    return jsonify({"success": ok, "msg": msg})

@app.route('/api/next', methods=['POST'])
def api_next():
    ok, msg = player_state.next_track(is_manual=True)
    return jsonify({"success": ok, "msg": msg}) if ok else (jsonify({"success": False, "error": msg}), 500)

@app.route('/api/prev', methods=['POST'])
def api_prev():
    ok, msg = player_state.prev_track(is_manual=True)
    return jsonify({"success": ok, "msg": msg}) if ok else (jsonify({"success": False, "error": msg}), 500)

@app.route('/api/volume', methods=['GET', 'POST'])
def api_volume():
    if request.method == 'POST':
        vol = int((request.json or {}).get("volume", 70))
        ok, msg = player_state.controller.set_volume(vol, is_manual=True)
        if ok:
            cfg = load_config()
            cfg["volume"] = vol
            save_config(cfg)
            return jsonify({"success": True, "msg": msg, "volume": vol})
        return jsonify({"success": False, "error": msg}), 500
    return jsonify({"volume": player_state.controller.get_volume()})

@app.route('/api/status', methods=['GET'])
def api_status():
    st = player_state.get_status()
    st["timestamp"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    return jsonify({"play": st})

@app.route('/api/history', methods=['GET'])
def api_history():
    all_data = player_state.recorder.get_all()
    hist = []
    for key, v in all_data.items():
        if key == 'tasks':
            continue
        if isinstance(v, dict) and 'url' in v and 'position_ms' in v:
            hist.append({
                'folder_key': key,
                'url': v.get('url', ''),
                'position_ms': v.get('position_ms', 0),
                'duration_ms': v.get('duration_ms', 0),
                'timestamp': v.get('timestamp', ''),
            })
    hist.sort(key=lambda x: x.get('timestamp', ''), reverse=True)
    return jsonify({'total': len(hist), 'recent': hist[:10]})


@app.route('/api/device-info', methods=['GET'])
def api_device_info():
    if not player_state or not player_state.controller:
        return jsonify({"error": "未连接任何设备"}), 400
    try:
        return jsonify(player_state.controller.get_device_info())
    except Exception as e:
        return jsonify({"error": str(e)}), 502


# ========== 定时任务 ==========

@app.route('/api/tasks', methods=['GET', 'POST'])
def api_tasks():
    if request.method == 'POST':
        data = request.json or {}
        tasks = task_recorder.get("tasks") or []
        tasks.append({
            "id": f"{int(time.time() * 1000)}_{random.randint(1000, 9999)}",
            "folder": data.get("folder"),
            "source": data.get("source", "local") or "local",
            "cron": data.get("cron", ""),
            "duration": int(data.get("duration", 20)),
            "enabled": True,
            "start_date": data.get("start_date", ""),
        })
        task_recorder.set("tasks", tasks)
        scheduler.refresh()
        return jsonify({"success": True})
    tasks = task_recorder.get("tasks") or []
    tasks.sort(key=lambda t: t.get("id", ""), reverse=True)
    return jsonify({"tasks": tasks})

@app.route('/api/tasks/update', methods=['POST'])
def api_tasks_update():
    data = request.json or {}
    tid = data.get("id")
    if not tid:
        return jsonify({"success": False, "error": "缺少任务ID"}), 400
    tasks = task_recorder.get("tasks") or []
    for t in tasks:
        if t.get("id") == tid:
            t["folder"] = data.get("folder", t.get("folder"))
            t["source"] = data.get("source", t.get("source", "local"))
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
    tid = (request.json or {}).get("id")
    if not tid:
        return jsonify({"success": False, "error": "缺少任务ID"}), 400
    tasks = [t for t in (task_recorder.get("tasks") or []) if t.get("id") != tid]
    task_recorder.set("tasks", tasks)
    scheduler.refresh()
    return jsonify({"success": True})

@app.route('/api/tasks/batch-delete', methods=['POST'])
def api_tasks_batch_delete():
    ids = (request.json or {}).get("ids", [])
    if not ids:
        return jsonify({"success": False, "error": "缺少任务ID列表"}), 400
    tasks = [t for t in (task_recorder.get("tasks") or []) if t.get("id") not in ids]
    task_recorder.set("tasks", tasks)
    scheduler.refresh()
    return jsonify({"success": True})

@app.route('/api/tasks/toggle', methods=['POST'])
def api_tasks_toggle():
    data = request.json or {}
    tid = data.get("id")
    enabled = data.get("enabled", True)
    if not tid:
        return jsonify({"success": False, "error": "缺少任务ID"}), 400
    tasks = task_recorder.get("tasks") or []
    for t in tasks:
        if t.get("id") == tid:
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
    return jsonify({"total": len(tasks), "enabled": sum(1 for t in tasks if t.get("enabled", True))})

@app.route('/api/tasks/current')
def api_tasks_current():
    return jsonify({"current": scheduler.get_current()})

@app.route('/api/tasks/preview')
def api_tasks_preview():
    return jsonify(scheduler.get_preview())

@app.route('/api/tasks/stop-current', methods=['POST'])
def api_tasks_stop_current():
    if scheduler.stop_current():
        return jsonify({"success": True})
    return jsonify({"success": False, "error": "没有正在执行的任务"})

@app.route('/api/tasks/refresh', methods=['POST'])
def api_tasks_refresh():
    scheduler.refresh()
    return jsonify({"success": True})


if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000, debug=True, use_reloader=False)