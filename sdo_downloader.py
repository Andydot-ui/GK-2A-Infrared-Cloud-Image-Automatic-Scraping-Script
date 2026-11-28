#!/usr/bin/env python3
"""
SDO图像下载器
每次成功下载一个图像后，只保留该文件夹中最新的文件（只保留1个文件）
在00,10,20,30,40,50分钟强制下载
支持配置文件，图像按下载时间命名
如果配置文件或文件夹不存在，自动创建默认配置文件和文件夹
静默运行，适合后台运行
"""

import requests
import time
import datetime
import os
import sys
import json
from pathlib import Path
import logging
import signal
from concurrent.futures import ThreadPoolExecutor, as_completed

# 默认基础目录
DEFAULT_BASE_DIR = os.environ.get('SDO_SAVE_DIR', '/vol1/1000/Cloud/Gallery/Sun')


class ConfigManager:
    """配置文件管理器"""
    
    @staticmethod
    def get_default_config(base_dir):
        """获取默认配置"""
        # 确保base_dir是字符串，不是Path对象
        base_dir_str = str(base_dir) if isinstance(base_dir, Path) else base_dir
        return {
            'base_dir': base_dir_str,
            'max_workers': 8,
            'timeout': 30,
            'image_sources': {
                # AIA图像 - 10种波长
                '0094': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_0094.jpg',
                '0131': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_0131.jpg',
                '0171': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_0171.jpg',
                '0193': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_0193.jpg',
                '0211': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_0211.jpg',
                '0304': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_0304.jpg',
                '0335': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_0335.jpg',
                '1600': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_1600.jpg',
                '1700': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_1700.jpg',
                '4500': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_4500.jpg',
                
                # HMI图像 - 2种
                'HMI_MAG': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_HMIIF.jpg',
                'HMI_IC': 'https://sdo.gsfc.nasa.gov/assets/img/latest/latest_1024_HMIIC.jpg',
            }
        }
    
    @staticmethod
    def load_or_create_config(base_dir):
        """
        加载配置文件，如果不存在则创建默认配置
        
        Args:
            base_dir: 基础目录路径
            
        Returns:
            dict: 配置字典
        """
        base_dir_path = Path(base_dir)
        
        # 确保基础目录存在
        base_dir_path.mkdir(parents=True, exist_ok=True)
        
        # 配置文件路径
        config_file = base_dir_path / 'sdo_config.json'
        
        # 如果配置文件不存在，创建默认配置
        if not config_file.exists():
            print(f"配置文件不存在，正在创建默认配置文件: {config_file}")
            try:
                return ConfigManager.create_default_config(config_file, base_dir_path)
            except Exception as e:
                print(f"创建配置文件失败，尝试创建空配置文件: {e}")
                # 如果创建失败，尝试创建空配置文件
                try:
                    config = ConfigManager.get_default_config(base_dir_path)
                    with open(config_file, 'w', encoding='utf-8') as f:
                        json.dump(config, f, indent=2, ensure_ascii=False)
                    config['config_file'] = str(config_file)
                    print(f"已创建默认配置文件: {config_file}")
                    return config
                except Exception as e2:
                    print(f"创建配置文件完全失败: {e2}")
                    sys.exit(1)
        
        try:
            # 加载现有配置文件
            with open(config_file, 'r', encoding='utf-8') as f:
                config = json.load(f)
            
            # 验证必要字段
            required_fields = ['base_dir', 'image_sources']
            for field in required_fields:
                if field not in config:
                    print(f"配置文件缺少必要字段: {field}，将重新创建")
                    return ConfigManager.create_default_config(config_file, base_dir_path)
            
            # 确保配置文件中的base_dir存在
            config_base_dir = Path(config['base_dir'])
            config_base_dir.mkdir(parents=True, exist_ok=True)
            
            # 设置配置文件路径
            config['config_file'] = str(config_file)
            
            return config
            
        except json.JSONDecodeError as e:
            print(f"配置文件格式错误，正在创建新的默认配置文件: {e}")
            return ConfigManager.create_default_config(config_file, base_dir_path)
        except Exception as e:
            print(f"加载配置文件失败，正在创建新的默认配置文件: {e}")
            return ConfigManager.create_default_config(config_file, base_dir_path)
    
    @staticmethod
    def create_default_config(config_file, base_dir):
        """创建默认配置文件"""
        try:
            config = ConfigManager.get_default_config(base_dir)
            with open(config_file, 'w', encoding='utf-8') as f:
                json.dump(config, f, indent=2, ensure_ascii=False)
            
            print(f"已创建默认配置文件: {config_file}")
            
            # 设置配置文件路径
            config['config_file'] = str(config_file)
            
            return config
        except Exception as e:
            print(f"创建配置文件失败: {e}")
            # 重新抛出异常，让上层处理
            raise


class SDOImageDownloader:
    """SDO图像下载器 - 只保留最新的文件"""
    
    def __init__(self, config):
        """初始化下载器"""
        self.config = config
        
        # 设置基础目录
        self.base_dir = Path(self.config['base_dir'])
        
        # 设置日志文件路径（与配置文件同一目录）
        config_dir = Path(self.config.get('config_file', self.base_dir / 'sdo_config.json')).parent
        self.log_file = config_dir / 'sdo_downloader.log'
        
        self._setup_logging()
        self._setup_directories()
        
        self.is_running = False
        self.download_count = 0
        self.error_count = 0
        self.last_force_minute = -1  # 记录上次强制下载的分钟数
        
        # 设置信号处理
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        self.logger.info("SDO图像下载器初始化完成")
        self.logger.info(f"基础目录: {self.base_dir}")
        self.logger.info(f"配置文件: {self.config.get('config_file')}")
        self.logger.info(f"日志文件: {self.log_file}")
        self.logger.info(f"配置的图像类型: {len(self.config['image_sources'])}种")
        self.logger.info("将在00,10,20,30,40,50分钟强制下载")
        self.logger.info("策略: 每个文件夹只保留最新的一个文件")
        
    def _setup_logging(self):
        """配置日志"""
        log_format = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        log_datefmt = '%Y-%m-%d %H:%M:%S'
        
        # 创建日志目录
        log_dir = self.log_file.parent
        if log_dir:
            log_dir.mkdir(parents=True, exist_ok=True)
        
        # 配置日志处理器
        file_handler = logging.FileHandler(self.log_file, encoding='utf-8')
        file_handler.setLevel(logging.INFO)
        file_handler.setFormatter(logging.Formatter(log_format, datefmt=log_datefmt))
        
        # 配置日志器
        self.logger = logging.getLogger('SDO-Downloader')
        self.logger.setLevel(logging.INFO)
        self.logger.addHandler(file_handler)
        
        # 抑制requests日志
        logging.getLogger('requests').setLevel(logging.WARNING)
        logging.getLogger('urllib3').setLevel(logging.WARNING)
    
    def _setup_directories(self):
        """创建所有需要的目录结构"""
        self.base_dir.mkdir(parents=True, exist_ok=True)
        
        # 为每个图像类型创建目录
        for folder_name in self.config['image_sources'].keys():
            folder_path = self.base_dir / folder_name
            folder_path.mkdir(parents=True, exist_ok=True)
        
        self.logger.info("所有目录结构创建完成")
    
    def _signal_handler(self, signum, frame):
        """处理系统信号"""
        self.logger.info("收到停止信号，正在关闭...")
        self.stop()
        sys.exit(0)
    
    def _cleanup_old_files(self, folder_path, keep_file):
        """
        清理文件夹中的旧文件，只保留指定的文件
        
        Args:
            folder_path: 文件夹路径
            keep_file: 要保留的文件路径
        """
        try:
            # 获取文件夹中所有的jpg文件
            all_files = list(folder_path.glob('*.jpg'))
            
            # 如果没有文件或只有一个文件，不需要清理
            if len(all_files) <= 1:
                return
            
            # 删除除了keep_file之外的所有文件
            deleted_count = 0
            for file_path in all_files:
                if file_path != keep_file:
                    try:
                        file_path.unlink()
                        deleted_count += 1
                    except Exception as e:
                        self.logger.error(f"删除文件失败 {file_path}: {e}")
            
            if deleted_count > 0:
                self.logger.debug(f"清理完成: 删除 {deleted_count} 个旧文件")
                
        except Exception as e:
            self.logger.error(f"清理文件时出错: {e}")
    
    def download_image(self, folder_name, url):
        """下载单个图像到指定文件夹"""
        # 使用当前时间作为文件名
        timestamp = datetime.datetime.utcnow()
        
        # 构建保存路径和文件名
        folder_path = self.base_dir / folder_name
        filename = f"{timestamp.strftime('%Y%m%d_%H%M%S')}.jpg"
        filepath = folder_path / filename
        
        try:
            # 设置请求头
            headers = {
                'User-Agent': 'SDO-Image-Downloader/3.0',
                'Accept': 'image/jpeg, */*',
                'Referer': 'https://sdo.gsfc.nasa.gov/'
            }
            
            # 下载图像
            response = requests.get(
                url, 
                timeout=self.config.get('timeout', 30),
                headers=headers
            )
            response.raise_for_status()
            
            # 保存文件
            with open(filepath, 'wb') as f:
                f.write(response.content)
            
            # 验证文件
            file_size = os.path.getsize(filepath)
            if file_size < 1024:  # 小于1KB可能是错误页面
                os.remove(filepath)
                self.logger.error(f"图像文件太小，可能下载失败: {folder_name}/{filename}")
                return False
            
            # 清理旧文件，只保留最新的这一个文件
            self._cleanup_old_files(folder_path, filepath)
            
            # 记录成功
            self.logger.info(f"下载成功: {folder_name}/{filename} ({file_size/1024:.1f} KB)")
            return True
            
        except requests.exceptions.Timeout:
            self.logger.error(f"下载超时: {folder_name}")
            return False
        except requests.exceptions.RequestException as e:
            self.logger.error(f"下载失败 {folder_name}: {e}")
            return False
        except Exception as e:
            self.logger.error(f"保存失败 {folder_name}: {e}")
            return False
    
    def download_all_images(self):
        """并发下载所有图像"""
        timestamp = datetime.datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        self.logger.info(f"开始下载图像批次: {timestamp}")
        
        success_count = 0
        total_count = len(self.config['image_sources'])
        
        if total_count == 0:
            self.logger.warning("没有配置任何图像，跳过下载")
            return False
        
        # 使用线程池并发下载
        max_workers = self.config.get('max_workers', 8)
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(self.download_image, folder_name, url): (folder_name, url)
                for folder_name, url in self.config['image_sources'].items()
            }
            
            for future in as_completed(futures):
                folder_name, url = futures[future]
                try:
                    if future.result():
                        success_count += 1
                except Exception as e:
                    self.logger.error(f"下载任务失败 {folder_name}: {e}")
        
        # 记录结果
        self.download_count += 1
        if success_count == total_count:
            self.logger.info(f"批次完成: {success_count}/{total_count} 全部成功")
        elif success_count > 0:
            self.error_count += 1
            self.logger.warning(f"批次完成: {success_count}/{total_count} 成功")
        else:
            self.error_count += 1
            self.logger.error(f"批次完成: 0/{total_count} 全部失败")
        
        return success_count > 0
    
    def _count_files(self):
        """统计各文件夹中的文件数量"""
        folder_stats = {}
        total_files = 0
        
        for folder_name in self.config['image_sources'].keys():
            folder_path = self.base_dir / folder_name
            if folder_path.exists():
                file_count = len(list(folder_path.glob('*.jpg')))
                folder_stats[folder_name] = file_count
                total_files += file_count
        
        return folder_stats, total_files
    
    def _find_latest_file(self, folder_name):
        """查找指定文件夹中最新的文件"""
        folder_path = self.base_dir / folder_name
        if not folder_path.exists():
            return None
        
        jpg_files = list(folder_path.glob('*.jpg'))
        if not jpg_files:
            return None
        
        # 按文件名排序（最新的时间戳最大）
        jpg_files.sort(key=lambda x: x.name, reverse=True)
        return jpg_files[0]
    
    def run(self):
        """主运行循环"""
        self.is_running = True
        start_time = datetime.datetime.now()
        
        self.logger.info("=== SDO图像下载器启动 ===")
        self.logger.info(f"开始时间: {start_time.strftime('%Y-%m-%d %H:%M:%S')}")
        self.logger.info(f"基础目录: {self.base_dir}")
        
        # 统计初始文件数量
        folder_stats, total_files = self._count_files()
        self.logger.info(f"初始文件统计: 总共 {total_files} 个文件")
        for folder_name, count in folder_stats.items():
            self.logger.info(f"  {folder_name}: {count} 个文件")
        
        # 立即执行一次下载
        try:
            self.download_all_images()
        except Exception as e:
            self.logger.error(f"初始下载失败: {e}")
        
        # 主循环
        while self.is_running:
            current_time = datetime.datetime.now()
            current_minute = current_time.minute
            
            # 检查是否为00,10,20,30,40,50分钟（每10分钟一次）
            if current_minute % 10 == 0 and current_minute != self.last_force_minute:
                self.logger.info(f"强制下载时间: {current_time.strftime('%H:%M')}")
                try:
                    self.download_all_images()
                except Exception as e:
                    self.logger.error(f"强制下载失败: {e}")
                
                self.last_force_minute = current_minute
            
            # 每小时记录一次状态
            if current_time.minute == 0 and current_time.second < 60:
                self._log_status()
            
            time.sleep(60)  # 每分钟检查一次
    
    def _log_status(self):
        """记录运行状态"""
        # 统计文件数量
        folder_stats, total_files = self._count_files()
        
        # 查找最新文件
        latest_files = {}
        for folder_name in self.config['image_sources'].keys():
            latest_file = self._find_latest_file(folder_name)
            if latest_file:
                # 从文件名中提取时间戳（YYYYMMDD_HHMMSS.jpg）
                filename = latest_file.name
                if filename.endswith('.jpg'):
                    timestamp_str = filename[:-4]  # 去掉.jpg
                    latest_files[folder_name] = timestamp_str
        
        status = {
            'running': self.is_running,
            'downloads': self.download_count,
            'errors': self.error_count,
            'total_files': total_files,
            'latest_files': latest_files
        }
        
        if self.download_count > 0:
            success_rate = (self.download_count - self.error_count) / self.download_count * 100
            status['success_rate'] = f"{success_rate:.1f}%"
        
        self.logger.info(f"运行状态: {status}")
    
    def stop(self):
        """停止下载器"""
        self.is_running = False
        
        self.logger.info("=== SDO图像下载器停止 ===")
        self.logger.info(f"总下载批次: {self.download_count}")
        self.logger.info(f"总错误次数: {self.error_count}")
        
        if self.download_count > 0:
            success_rate = (self.download_count - self.error_count) / self.download_count * 100
            self.logger.info(f"总体成功率: {success_rate:.1f}%")


def main():
    """主函数"""
    import argparse
    
    parser = argparse.ArgumentParser(
        description='SDO图像下载器 - 自动创建配置文件和文件夹',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
使用示例:
  python3 sdo_downloader.py                     # 使用默认目录
  python3 sdo_downloader.py -d /data/Sun       # 指定基础目录
  nohup python3 sdo_downloader.py > /dev/null 2>&1 &  # 后台运行
  
文件位置:
  配置文件: <基础目录>/sdo_config.json
  日志文件: <基础目录>/sdo_downloader.log
  
如果配置文件或文件夹不存在，程序会自动创建。
        """
    )
    
    parser.add_argument(
        '-d', '--directory',
        type=str,
        default=DEFAULT_BASE_DIR,
        help=f'基础目录（默认: {DEFAULT_BASE_DIR}）'
    )
    
    args = parser.parse_args()
    
    # 确定基础目录
    base_dir = Path(args.directory)
    
    print(f"基础目录: {base_dir}")
    print("正在检查配置文件和目录...")
    
    # 加载或创建配置
    config = ConfigManager.load_or_create_config(base_dir)
    
    print("配置加载完成，正在启动下载器...")
    print(f"图像保存到: {base_dir}")
    print(f"配置文件: {base_dir}/sdo_config.json")
    print(f"日志文件: {base_dir}/sdo_downloader.log")
    print(f"下载图像类型: {len(config['image_sources'])}种")
    print("运行中... (按Ctrl+C停止)")
    
    # 运行下载器
    try:
        downloader = SDOImageDownloader(config)
        downloader.run()
    except KeyboardInterrupt:
        print("\n程序被用户中断", file=sys.stderr)
        sys.exit(0)
    except Exception as e:
        print(f"程序启动失败: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
