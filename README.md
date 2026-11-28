# GK-2A / FY-4B / SDO 卫星云图自动下载器

用 Python 脚本自动爬取卫星云图，可部署在服务器（NAS / 云主机）上长期运行。

| 脚本 | 数据源 | 内容 | 时间间隔 |
|---|---|---|---|
| `FY4B_FullDisk_downloader.py` | FY-4B | 全盘彩色图（GCLR） | 15 分钟 |
| `GK2A_Infrared_downloader.py` | GK-2A | 红外增强图（10.5 μm） | 实时 |
| `GK2A_Color_downloader.py` | GK-2A | 全彩图 | 实时 |
| `sdo_downloader.py` | SDO | 太阳同步轨道图（12 种类型） | 实时 |

## 一、快速开始

### 1. 本地运行

```bash
pip install requests

python3 FY4B_FullDisk_downloader.py
python3 GK2A_Infrared_downloader.py
python3 GK2A_Color_downloader.py
python3 sdo_downloader.py
```

后台常驻（Linux）：

```bash
nohup python3 FY4B_FullDisk_downloader.py >> /var/log/monitor_download.log 2>&1 &
```

### 2. Docker 运行（推荐）

镜像已发布到 GitHub Container Registry，**任何人无需登录即可拉取**：

```bash
docker pull ghcr.io/andydot-ui/sat-downloader:latest
```

启动：

```bash
docker run -d --name sat-downloader --restart unless-stopped \
  -v /宿主机路径/Gallery:/data/Gallery \
  -v /宿主机路径/logs:/data/logs \
  ghcr.io/andydot-ui/sat-downloader:latest
```

> 镜像基于 **linux/arm64**（适用于 OEC-Turbo、玩客云等 ARM64 设备）。
> 经过多阶段优化，体积约 **217 MB**（传统构建约 600 MB）。

### 3. 在飞牛 fnOS 上运行

通过 Container Station 创建容器：

| 配置项 | 值 |
|---|---|
| 镜像 | `ghcr.io/andydot-ui/sat-downloader:latest` |
| 目录映射 1 | `/vol1/1000/Cloud/Gallery` → `/data/Gallery` |
| 目录映射 2 | `/vol1/1000/Cloud/logs` → `/data/logs` |

命令行方式：

```bash
docker run -d --name sat-downloader --restart unless-stopped \
  -v /vol1/1000/Cloud/Gallery:/data/Gallery \
  -v /vol1/1000/Cloud/logs:/data/logs \
  ghcr.io/andydot-ui/sat-downloader:latest
```

## 二、配置

所有保存目录与日志目录都可通过**环境变量**覆盖，未设置时使用默认值（与原脚本一致）。

| 环境变量 | 默认值 | 说明 |
|---|---|---|
| `FY4B_SAVE_DIR` | `/data/Gallery/FY4B/FullDisk` | FY-4B 图片保存目录 |
| `FY4B_LOG_DIR` | `/data/logs/FY4B_FullDisk` | FY-4B 日志目录 |
| `GK2A_SAVE_DIR` | `/data/Gallery/GK-2A/Infrared` | GK-2A 红外图保存目录 |
| `GK2A_LOG_DIR` | `/data/logs/GK2A_Infrared` | GK-2A 日志目录 |
| `SDO_SAVE_DIR` | `/data/Gallery/Sun` | SDO 图片保存目录 |

示例（自定义路径）：

```bash
docker run -d --name sat-downloader --restart unless-stopped \
  -v /mnt/data:/data \
  -e FY4B_SAVE_DIR=/data/myphotos/fy4b \
  -e GK2A_SAVE_DIR=/data/myphotos/ir \
  -e SDO_SAVE_DIR=/data/myphotos/sun \
  ghcr.io/andydot-ui/sat-downloader:latest
```

## 三、目录结构

```
/data
├── Gallery
│   ├── FY4B/FullDisk/        # FY-4B 全盘图（FY4B_FullDisk_YYYYMMDDHHMM.jpg）
│   ├── GK-2A/Infrared/       # GK-2A 红外图
│   └── Sun/                 # SDO 图
│       ├── 0304/ 1700/ 4500/ ...
│       ├── HMI_IC/ HMI_MAG/
│       └── sdo_config.json
└── logs
    ├── FY4B_FullDisk/fy4b_fulldisk_download.log
    └── GK2A_Infrared/gk2a_infrared_download.log
```

## 四、行为说明

- **断点续传**：记录已下载时间戳，重启后只补下载缺失部分
- **文件校验**：验证文件头（JPG 魔数 `FF D8`）与最小大小，过滤无效文件
- **自动重试**：失败自动重试，间隔递增；FY-4B 失败后 10 分钟重试
- **历史记录**：JSON 格式保存在日志目录，可查看已下载时间点
- **幂等下载**：已存在且校验通过的文件会跳过

## 五、从源码构建镜像

```bash
git clone https://github.com/Andydot-ui/GK-2A-Infrared-Cloud-Image-Automatic-Scraping-Script.git
cd GK-2A-Infrared-Cloud-Image-Automatic-Scraping-Script
docker build -t sat-downloader:latest .
```

推送（需 `write:packages` 权限）：

```bash
docker login ghcr.io -u Andydot-ui
docker tag sat-downloader:latest ghcr.io/andydot-ui/sat-downloader:latest
docker push ghcr.io/andydot-ui/sat-downloader:latest
```

仓库内置 GitHub Actions 工作流，推送 `Dockerfile` 或脚本变更时**自动构建并发布**到 GHCR：

```
.github/workflows/build-push.yml
```

## 六、常见问题

**下载不到图片？**
检查网络能否访问数据源域名（`img.nsmc.org.cn`），以及日志目录中的 `.log` 文件。

**图片重复下载？**
确认日志目录挂载正确；`fy4b_download_history.json` 等历史文件需要持久化，否则重启后会重复下载。

**磁盘占用增长快？**
FY-4B 全盘图每 15 分钟一张、每张约 2 MB；SDO 每分钟多张。建议定期清理或用外接硬盘归档。

## 七、爬取示例

GK-2A 红外图片（10.5 微米）

<img width="1375" height="1409" alt="gk2a_ami_le1b_ir105_fd020ge_202511141840 srv" src="https://github.com/user-attachments/assets/a072d95b-8837-4453-b6d6-ad844b6ce7ce" />

GK-2A 全彩图片

<img width="1375" height="1409" alt="gk2a_ami_le1b_rgb-true_fd010ge_202511150230 srv" src="https://github.com/user-attachments/assets/11ccadae-5d22-4214-aa9d-ed1e76ed1bb1" />

FY-4B 全盘彩色图片

![FY4B_FullDisk_202511150445(1)](https://github.com/user-attachments/assets/fc238d7d-316b-49f9-90c9-d8a2f33c6b1b)

## License

GPL-3.0