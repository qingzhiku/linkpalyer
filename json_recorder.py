import json
import threading
import time
from pathlib import Path


class JsonRecorder:
    """通用 JSON 文件读写器，线程安全"""

    def __init__(self, file_path):
        self.file_path = Path(file_path)
        self.lock = threading.Lock()
        self.write_timeout = 2
        self.read_timeout = 2
        self.file_path.parent.mkdir(parents=True, exist_ok=True)
        if not self.file_path.exists():
            self._save({})

    def _load(self):
        deadline = time.time() + self.read_timeout
        while time.time() < deadline:
            try:
                if not self.file_path.exists():
                    return {}
                with open(self.file_path, 'r', encoding='utf-8') as f:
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
                tmp_path = self.file_path.with_suffix(".tmp")
                with open(tmp_path, 'w', encoding='utf-8') as f:
                    json.dump(data, f, ensure_ascii=False, indent=2)
                tmp_path.replace(self.file_path)
                return True
            except (PermissionError, OSError):
                time.sleep(0.1)
        try:
            with open(self.file_path, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
            return True
        except:
            return False

    def get(self, key):
        data = self._load()
        return data.get(key)

    def set(self, key, value):
        with self.lock:
            data = self._load()
            data[key] = value
            return self._save(data)

    def delete(self, key):
        with self.lock:
            data = self._load()
            if key in data:
                del data[key]
                return self._save(data)
            return True

    def clean(self):
        with self.lock:
            return self._save({})

    def keys(self):
        return list(self._load().keys())

    def all(self):
        return self._load()