"""存储后端插件化模块

支持多种存储方式：
- local: 本地文件系统
- minio: MinIO 对象存储
- hybrid: 双模存储（本地 + MinIO）
"""

import os
import json
import logging
import mimetypes
from pathlib import Path
from abc import ABC, abstractmethod
from urllib.parse import unquote

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s', force=True)
logger = logging.getLogger(__name__)


class StorageBackend(ABC):
    """存储后端抽象基类"""
    
    @abstractmethod
    def exists(self, path: str) -> bool:
        """检查文件是否存在"""
        pass
    
    @abstractmethod
    def is_dir(self, path: str) -> bool:
        """检查是否是目录"""
        pass
    
    @abstractmethod
    def list_dir(self, path: str):
        """列出目录内容"""
        pass
    
    @abstractmethod
    def read_file(self, path: str, offset: int = 0, size: int = None):
        """读取文件"""
        pass
    
    @abstractmethod
    def get_public_url(self, path: str) -> str:
        """获取文件的公开 URL"""
        pass
    
    @abstractmethod
    def get_file_info(self, path: str) -> dict:
        """获取文件信息（大小、修改时间等）"""
        pass


class LocalStorage(StorageBackend):
    """本地文件系统存储后端"""
    
    def __init__(self, base_path: str):
        self.base_path = Path(base_path).resolve()
        self.base_path.mkdir(parents=True, exist_ok=True)
    
    def _get_full_path(self, relative_path: str) -> Path:
        full_path = (self.base_path / relative_path).resolve()
        if not str(full_path).startswith(str(self.base_path)):
            raise ValueError(f"路径越界: {relative_path}")
        return full_path
    
    def exists(self, path: str) -> bool:
        try:
            return self._get_full_path(path).exists()
        except:
            return False
    
    def is_dir(self, path: str) -> bool:
        try:
            return self._get_full_path(path).is_dir()
        except:
            return False
    
    def list_dir(self, path: str):
        full_path = self._get_full_path(path)
        if not full_path.exists():
            return []
        items = []
        for item in sorted(full_path.iterdir(), key=lambda x: (not x.is_dir(), x.name.lower())):
            suffix = item.suffix.lower() if item.is_file() else ""
            is_audio = suffix in ['.mp3', '.wav', '.m4a', '.flac', '.ogg', '.aac', '.wma']
            items.append({
                "name": item.name,
                "type": "folder" if item.is_dir() else ("audio" if is_audio else "other"),
                "size": item.stat().st_size if item.is_file() else 0,
                "suffix": suffix
            })
        return items
    
    def read_file(self, path: str, offset: int = 0, size: int = None):
        full_path = self._get_full_path(path)
        with open(full_path, 'rb') as f:
            f.seek(offset)
            return f.read(size)
    
    def get_public_url(self, path: str) -> str:
        return f"http://localhost:8080/audio/{path}"
    
    def get_file_info(self, path: str) -> dict:
        full_path = self._get_full_path(path)
        if not full_path.exists():
            return None
        stat = full_path.stat()
        return {
            "size": stat.st_size,
            "modified_time": stat.st_mtime,
            "is_dir": full_path.is_dir()
        }


class MinioStorage(StorageBackend):
    """MinIO 对象存储后端"""
    
    def __init__(self, endpoint: str, access_key: str, secret_key: str,
                 bucket: str, use_ssl: bool = False, public_url: str = None):
        try:
            from minio import Minio
        except ImportError:
            raise ImportError("请安装 minio: pip install minio")
        
        self.client = Minio(
            endpoint,
            access_key=access_key,
            secret_key=secret_key,
            secure=use_ssl
        )
        self.bucket = bucket
        self.public_url = public_url or f"http://{endpoint}/{bucket}"
        
        if not self.client.bucket_exists(bucket):
            self.client.make_bucket(bucket)
            logger.info(f"创建 MinIO bucket: {bucket}")
    
    def _check_object(self, path: str) -> dict:
        try:
            stat = self.client.stat_object(self.bucket, path)
            return {
                "size": stat.size,
                "modified_time": stat.last_modified.timestamp(),
                "content_type": stat.content_type
            }
        except Exception as e:
            logger.debug(f"检查对象失败: {path} - {e}")
            return None
    
    def exists(self, path: str) -> bool:
        return self._check_object(path) is not None
    
    def is_dir(self, path: str) -> bool:
        if path.endswith('/'):
            try:
                objects = self.client.list_objects(self.bucket, prefix=path, recursive=False)
                return any(True for _ in objects)
            except:
                return False
        return False
    
    def list_dir(self, path: str):
        prefix = path if path.endswith('/') else path + '/'
        items = []
        try:
            objects = self.client.list_objects(self.bucket, prefix=prefix, recursive=False)
            for obj in objects:
                obj_name = obj.object_name
                if obj_name == prefix:
                    continue
                relative = obj_name[len(prefix):]
                is_folder = relative.endswith('/')
                if not is_folder:
                    suffix = Path(relative).suffix.lower()
                    is_audio = suffix in ['.mp3', '.wav', '.m4a', '.flac', '.ogg', '.aac', '.wma']
                    items.append({
                        "name": relative.split('/')[0] if '/' in relative else relative,
                        "type": "folder" if is_folder else ("audio" if is_audio else "other"),
                        "size": obj.size,
                        "suffix": suffix if not is_folder else ""
                    })
        except Exception as e:
            logger.error(f"列出 MinIO 目录失败: {path} - {e}")
        return items
    
    def read_file(self, path: str, offset: int = 0, size: int = None):
        try:
            response = self.client.get_object(self.bucket, path)
            data = response.read(size)
            response.close()
            response.disconnect()
            return data
        except Exception as e:
            logger.error(f"读取 MinIO 文件失败: {path} - {e}")
            return None
    
    def get_public_url(self, path: str) -> str:
        return f"{self.public_url}/{path}"
    
    def get_file_info(self, path: str) -> dict:
        info = self._check_object(path)
        if info:
            return {
                "size": info["size"],
                "modified_time": info["modified_time"],
                "is_dir": False,
                "content_type": info.get("content_type", "application/octet-stream")
            }
        return None


class HybridStorage(StorageBackend):
    """混合存储：本地 + MinIO 双模"""
    
    def __init__(self, local_backend: LocalStorage, minio_backend: MinioStorage = None,
                 strategy: str = "prefer_local"):
        self.local = local_backend
        self.minio = minio_backend
        self.strategy = strategy  # "prefer_local", "prefer_minio", "local_first", "minio_first"
    
    def _should_check_local(self, path: str) -> bool:
        if self.strategy == "prefer_minio":
            return not self.minio or self.minio.exists(path)
        return True
    
    def exists(self, path: str) -> bool:
        if self._should_check_local(path):
            if self.local.exists(path):
                return True
        if self.minio and self.minio.exists(path):
            return True
        return False
    
    def is_dir(self, path: str) -> bool:
        return self.local.is_dir(path) or (self.minio and self.minio.is_dir(path))
    
    def list_dir(self, path: str):
        local_items = self.local.list_dir(path)
        if not self.minio:
            return local_items
        
        minio_items = self.minio.list_dir(path)
        local_names = {item["name"] for item in local_items}
        
        for item in minio_items:
            if item["name"] not in local_names:
                local_items.append(item)
        
        return local_items
    
    def read_file(self, path: str, offset: int = 0, size: int = None):
        if self.local.exists(path):
            return self.local.read_file(path, offset, size)
        if self.minio:
            return self.minio.read_file(path, offset, size)
        return None
    
    def get_public_url(self, path: str) -> str:
        if self.local.exists(path):
            return self.local.get_public_url(path)
        if self.minio:
            return self.minio.get_public_url(path)
        return f"http://localhost:8080/audio/{path}"
    
    def get_file_info(self, path: str) -> dict:
        info = self.local.get_file_info(path)
        if info:
            return info
        if self.minio:
            return self.minio.get_file_info(path)
        return None


def create_storage_backend(config: dict) -> StorageBackend:
    """根据配置创建存储后端实例"""
    storage_type = config.get("storage_type", "local")
    
    if storage_type == "minio":
        return MinioStorage(
            endpoint=config["minio_endpoint"],
            access_key=config["minio_access_key"],
            secret_key=config["minio_secret_key"],
            bucket=config.get("minio_bucket", "audio"),
            use_ssl=config.get("minio_use_ssl", False),
            public_url=config.get("minio_public_url")
        )
    elif storage_type == "hybrid":
        local = LocalStorage(config.get("audio_local_path", "/app/audio"))
        minio = None
        if config.get("minio_endpoint"):
            minio = MinioStorage(
                endpoint=config["minio_endpoint"],
                access_key=config["minio_access_key"],
                secret_key=config["minio_secret_key"],
                bucket=config.get("minio_bucket", "audio"),
                use_ssl=config.get("minio_use_ssl", False),
                public_url=config.get("minio_public_url")
            )
        return HybridStorage(local, minio, config.get("hybrid_strategy", "prefer_local"))
    else:
        return LocalStorage(config.get("audio_local_path", "/app/audio"))


class StorageManager:
    """存储区域管理器：管理多个存储区域（本地 + 多个远程）"""
    
    def __init__(self, config: dict):
        self.config = config
        self.storages = {}
        self._init_storages()
    
    def _init_storages(self):
        """初始化所有存储区域"""
        if "audio_storages" not in self.config:
            self.config["audio_storages"] = []
        
        self.storages = {}
        storages_config = self.config.get("audio_storages", [])
        
        for idx, storage_config in enumerate(storages_config):
            storage_type = storage_config.get("type", "local")
            name = storage_config.get("name", f"storage_{idx}")
            
            if storage_type == "local":
                backend = LocalStorage(storage_config.get("path", "/app/audio"))
                self.storages[name] = {
                    "type": "local",
                    "name": name,
                    "backend": backend,
                    "config": storage_config
                }
            elif storage_type == "minio":
                backend = MinioStorage(
                    endpoint=storage_config["endpoint"],
                    access_key=storage_config["access_key"],
                    secret_key=storage_config["secret_key"],
                    bucket=storage_config.get("bucket", "audio"),
                    use_ssl=storage_config.get("use_ssl", False),
                    public_url=storage_config.get("public_url")
                )
                self.storages[name] = {
                    "type": "minio",
                    "name": name,
                    "backend": backend,
                    "config": storage_config
                }
        
        if not self.storages:
            self.storages["default"] = {
                "type": "local",
                "name": "默认本地",
                "backend": LocalStorage(self.config.get("audio_local_path", "/app/audio")),
                "config": {"type": "local", "path": self.config.get("audio_local_path", "/app/audio"), "name": "默认本地"}
            }
    
    def get_storage(self, name: str = None) -> dict:
        """获取存储区域"""
        if name and name in self.storages:
            return self.storages[name]
        names = list(self.storages.keys())
        if names:
            return self.storages[names[0]]
        return None
    
    def list_storages(self) -> list:
        """列出所有存储区域"""
        return [
            {
                "name": s["name"],
                "type": s["type"],
                "id": name
            } for name, s in self.storages.items()
        ]
    
    def add_storage(self, storage_config: dict) -> bool:
        """添加存储区域"""
        name = storage_config.get("name")
        if not name or name in self.storages:
            name = f"storage_{len(self.storages)}"
            storage_config["name"] = name
        
        storage_type = storage_config.get("type", "local")
        
        if storage_type == "local":
            backend = LocalStorage(storage_config.get("path", "/app/audio"))
        elif storage_type == "minio":
            backend = MinioStorage(
                endpoint=storage_config["endpoint"],
                access_key=storage_config["access_key"],
                secret_key=storage_config["secret_key"],
                bucket=storage_config.get("bucket", "audio"),
                use_ssl=storage_config.get("use_ssl", False),
                public_url=storage_config.get("public_url")
            )
        else:
            return False
        
        self.storages[name] = {
            "type": storage_type,
            "name": name,
            "backend": backend,
            "config": storage_config
        }
        
        self.config.setdefault("audio_storages", [])
        if storage_config not in self.config["audio_storages"]:
            self.config["audio_storages"].append(storage_config)
        
        return True
    
    def remove_storage(self, name: str) -> bool:
        """移除存储区域"""
        if name in self.storages:
            del self.storages[name]
            self.config.setdefault("audio_storages", [])
            self.config["audio_storages"] = [
                s for s in self.config["audio_storages"] 
                if s.get("name") != name
            ]
            return True
        return False
    
    def list_files(self, storage_name: str = None, path: str = ""):
        """列出文件"""
        storage = self.get_storage(storage_name)
        if storage:
            return storage["backend"].list_dir(path)
        return []
    
    def get_public_url(self, storage_name: str, path: str) -> str:
        """获取文件的公开 URL"""
        storage = self.get_storage(storage_name)
        if storage:
            return storage["backend"].get_public_url(path)
        return f"http://localhost:8080/audio/{path}"
    
    def search_all(self, keyword: str) -> dict:
        """在所有存储区域搜索文件"""
        results = {}
        for name, storage in self.storages.items():
            try:
                if storage["type"] == "local":
                    base = storage["backend"].base_path
                    if base.exists():
                        for item in base.rglob("*"):
                            if keyword.lower() in item.name.lower():
                                results.setdefault(name, []).append(str(item.relative_to(base)))
                elif storage["type"] == "minio":
                    pass
            except Exception as e:
                logger.debug(f"搜索存储 {name} 失败: {e}")
        return results