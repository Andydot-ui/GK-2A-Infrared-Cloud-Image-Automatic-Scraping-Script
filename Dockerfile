#
# 卫星云图自动下载器镜像
# 数据源: FY-4B 全盘图 / GK-2A 红外图 / 太阳同步轨道(SDO)图
#
# 使用:
#   docker run -d --name sat-downloader \
#     -v /你的路径/Gallery:/data/Gallery \
#     -v /你的路径/logs:/data/logs \
#     ghcr.io/andydot-ui/sat-downloader:latest
#
# 可用环境变量覆盖保存/日志目录 (默认见下):
#   FY4B_SAVE_DIR, FY4B_LOG_DIR
#   GK2A_SAVE_DIR, GK2A_LOG_DIR
#   SDO_SAVE_DIR
#   INTERVAL (轮询间隔秒, 默认 300)

FROM debian:bookworm

LABEL org.opencontainers.image.title="sat-downloader" \
      org.opencontainers.image.description="卫星云图自动下载器 (FY-4B / GK-2A / SDO)" \
      org.opencontainers.image.licenses="GPL-3.0" \
      org.opencontainers.image.source="https://github.com/Andydot-ui/GK-2A-Infrared-Cloud-Image-Automatic-Scraping-Script"

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1
# 目录默认沿用脚本内置值（/vol1/1000/Cloud/...），可用环境变量覆盖：
#   FY4B_SAVE_DIR, FY4B_LOG_DIR, GK2A_SAVE_DIR, GK2A_LOG_DIR, SDO_SAVE_DIR

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      python3 python3-pip ca-certificates tzdata procps \
 && rm -rf /var/lib/apt/lists/* \
 && pip3 install --no-cache-dir --break-system-packages requests

WORKDIR /app
COPY FY4B_FullDisk_downloader.py GK2A_Infrared_downloader.py GK2A_Color_downloader.py sdo_downloader.py ./
COPY LICENSE README.md ./

# 建立默认数据目录 (挂载卷会覆盖)
RUN mkdir -p /data/Gallery/FY4B/FullDisk /data/Gallery/GK-2A/Infrared /data/Gallery/Sun \
             /data/logs/FY4B_FullDisk /data/logs/GK2A_Infrared

# 健康检查: 检查下载进程是否存活
HEALTHCHECK --interval=60s --timeout=10s --start-period=60s --retries=3 \
  CMD python3 -c "import glob,os,sys; sys.exit(0 if any('downloader.py' in open(f,'rb').read(4096).decode('utf-8','ignore') for f in glob.glob('/proc/[0-9]*/cmdline')) else 1)"

CMD ["/bin/bash", "-c", "python3 FY4B_FullDisk_downloader.py & python3 GK2A_Infrared_downloader.py & python3 GK2A_Color_downloader.py & python3 sdo_downloader.py & wait"]