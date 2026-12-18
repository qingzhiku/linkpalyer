```markdown
# LinkPlay 听书管家

控制 LinkPlay 设备播放本地 / MinIO 音频的 Flask 管理器，支持：
- 主目录（本地）+ 多个 MinIO 源
- 文件管理（浏览、上传、新建、删除、重命名、复制、移动、文本编辑）
- 文件夹级断点续播（本地和 MinIO 都写 `progress.json`）
- 定时任务（cron，按源 + 文件夹选择）
- 统一媒体代理 `/media/...`，设备只访问本服务，不直连 MinIO
- RESTful API + Swagger UI

## 快速开始

### 本地运行

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python app.py
```

默认监听 `0.0.0.0:5000`。

### Docker

```bash
docker run -d \
  -p 5000:5000 \
  -p 8080:8080 \
  -v /path/to/audio:/app/audio \
  -v /path/to/data:/app \
  --name linkplay_manager \
  docker1.qingzhiku.com/linkplay_manager:latest
```

### docker-compose

```yaml
services:
  linkplay_manager:
    image: docker1.qingzhiku.com/linkplay_manager:latest
    ports:
      - "5000:5000"
      - "8080:8080"
    volumes:
      - ./audio:/app/audio
      - ./data:/app
    restart: unless-stopped
```

## 启动前要配的 3 个地址

打开 `/config` 页面，或直接编辑 `config.json`：

```json
{
  "linkplay_ip": "192.168.1.100",
  "linkplay_port": 80,
  "volume": 70,
  "local_ip": "192.168.1.8",
  "local_port": 8080,
  "use_https": false,
  "audio_local_path": "/app/audio",
  "audio_storages": []
}
```

- `linkplay_ip` / `linkplay_port`：音响设备地址
- `local_ip` / `local_port`：**音响能访问到的本机地址**，用于拉取 `/media/...` 音频流
- `audio_local_path`：本地主音频目录（唯一本地入口）

> 注意：`local_ip` 不能写 `127.0.0.1`，必须是音响能访问的局域网 IP。

## 添加 MinIO 源

`/config` → 音频目录 → 添加 MinIO 目录，填：

- 唯一标识名称（例如 `qingzhiku`，作为 `source=minio:qingzhiku`）
- Endpoint：`host:port`，不要带 `http://`
- Access Key / Secret Key
- Bucket
- 目录路径（前缀，可选）
- 是否启用 SSL

点“测试 MinIO 连接”确认可访问，保存配置。

之后文件管理里顶部“管理对象”可切换：
- 🏠 主目录（本地）
- 🌐 MinIO 源

## 使用流程

### 1. 文件管理

打开 `/files`：
- 顶部选择管理对象（本地 / 某个 MinIO）
- 浏览目录、上传、新建文件夹、重命名、删除、复制/移动
- 文本类文件可点开用 Monaco 编辑保存
- 音频文件点“播放”会走 `/api/play`

远程 MinIO 同样支持上传、删除、重命名、复制、移动（同源内）、文本编辑。

### 2. 播放与断点

播放以“文件夹”为断点单位：
- 本地 key：`/app/audio/书名` 这类绝对路径
- MinIO key：`minio:<name>:<folder_prefix>`

断点保存在 `progress.json`。重新播放同一文件夹会从上次位置继续；文件播放完会切下一个。

首页“最近播放”也可点击恢复。

### 3. 定时任务

打开 `/tasks` → 创建任务：
- 选择存储源（主目录 / MinIO）
- 选择文件夹（按源懒加载）
- 设置 cron（支持每天、每周、每月、每 N 分钟/小时/天、自定义 5 段 cron）
- 设置每次播放时长（分钟）

任务触发后调用 `player_state.resume(folder, source)`，本地/远程行为一致。

## 媒体访问

设备访问的是本服务的代理地址，而不是 MinIO：

- 本地：`http://<local_ip>:<local_port>/media/local/<相对路径>`
- MinIO：`http://<local_ip>:<local_port>/media/minio/<source_name>/<object>`

MinIO 代理由本服务读取对象并流式转发，设备不需要访问 MinIO 或持有密钥。

## API 与 Swagger

- Swagger UI：`http://<host>:5000/docs`
- OpenAPI：`http://<host>:5000/openapi.json`

常用接口：

| 路径 | 方法 | 说明 |
|---|---|---|
| `/api/storages` | GET | 存储源列表 |
| `/api/files` | GET/POST/DELETE | 列目录 / 上传 / 删除 |
| `/api/files/search` | GET | 搜索文件 |
| `/api/files/copy` `/api/files/move` | POST | 复制 / 移动 |
| `/api/directory` | POST/DELETE | 新建/删除目录 |
| `/api/rename` | POST | 重命名 |
| `/api/files/read` `/api/files/write` | POST | 文本读取/保存 |
| `/api/play` | POST | 播放文件夹或单文件 |
| `/api/resume` | POST | 按 URL/source 恢复 |
| `/api/stop` `/api/next` `/api/prev` | POST | 控制 |
| `/api/volume` | GET/POST | 音量 |
| `/api/status` | GET | 当前播放状态 |
| `/api/history` | GET | 最近播放 |
| `/api/tasks` | GET/POST | 任务列表/创建 |
| `/api/tasks/update` `/delete` `/toggle` | POST | 任务操作 |
| `/api/tasks/current` `/preview` | GET | 当前/预览 |
| `/api/tasks/stop-current` | POST | 停止当前任务 |
| `/api/config` | GET/POST | 配置 |

示例：

```bash
# 播放 MinIO 某文件夹（断点续播）
curl -X POST http://localhost:5000/api/play \
  -H "Content-Type: application/json" \
  -d '{"source":"minio:qingzhiku","folder":"书籍1"}'

# 播放本地单文件
curl -X POST http://localhost:5000/api/play \
  -H "Content-Type: application/json" \
  -d '{"source":"local","file":"书籍1/chapter1.mp3"}'

# 查看状态
curl http://localhost:5000/api/status

# 创建定时任务（每周一 9:00，播放 20 分钟）
curl -X POST http://localhost:5000/api/tasks \
  -H "Content-Type: application/json" \
  -d '{"source":"local","folder":"书籍1","cron":"0 9 * * 1","duration":20}'
```

## AI / 总控接入

本服务只做执行端，提供 RESTful API + OpenAPI。AI 总控可以直接读取 `/openapi.json` 做 function calling；如果总控支持 MCP，可写一个薄 `mcp_server.py` 转调这些 HTTP 接口，不需要把播放逻辑搬进 MCP。

## 常见问题

**音响连不上 / 播放失败**
1. `linkplay_ip` 是否可达：`curl http://<linkplay_ip>/httpapi.asp?command=getStatusEx`
2. `local_ip` 是否音响能访问，不能是 `127.0.0.1`
3. 防火墙是否放行 `local_port` 和 `5000`

**MinIO 连接成功但浏览/播放失败**
1. 检查 endpoint 是否带了 `http://`（应去掉）
2. bucket 是否存在
3. access key 是否有 ListBucket / GetObject 权限
4. `use_ssl` 与 MinIO 实际协议一致

**远程断点/下一首异常**
- 检查 `config.json` 里该 MinIO 源的 `name` 是否与 URL 中 `minio:<name>` 一致
- 检查日志 `/api/play`、`/api/resume` 的 source/folder 参数

**定时任务不触发**
- 检查 `tasks.json` 中 `enabled` 和 `cron`
- 日志搜 `[TaskScheduler] 触发!`
- 确认系统时间

**上传 MinIO 慢**
- 上传先落临时文件再 `fput_object`，大文件会先写本地临时目录，确认磁盘足够

## 目录结构

```text
app.py                Flask 入口、路由、source 层
player.py             LinkPlay 控制、Router、Recorder、State
task_scheduler.py     定时调度器、cron 解析
json_recorder.py      任务 JSON 读写
static/openapi.json   OpenAPI 契约
static/docs.html      Swagger UI
templates/            index/files/tasks/config/nav
config.json           运行配置
progress.json         断点记录
tasks.json            任务列表
```

## 许可证

MIT License
```