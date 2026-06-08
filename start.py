#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Agent集群通讯系统 v2 - 启动脚本
用法: python start.py <agent_name> [--daemon]
"""

import os
import sys
import time
import signal
import yaml
import logging
from pathlib import Path
from datetime import datetime

# 添加当前目录到Python路径
sys.path.insert(0, str(Path(__file__).parent))

from sqlite_message_queue import SQLiteMessageQueue

# 加载配置
CONFIG_PATH = Path(__file__).parent / "config.yaml"
if CONFIG_PATH.exists():
    with open(CONFIG_PATH, 'r', encoding='utf-8') as f:
        CONFIG = yaml.safe_load(f)
else:
    CONFIG = {}

# 配置日志
LOG_LEVEL = CONFIG.get('logging', {}).get('level', 'INFO')
LOG_FILE = CONFIG.get('logging', {}).get('file', 'agent_cluster.log')
LOG_CONSOLE = CONFIG.get('logging', {}).get('console', True)

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE, encoding='utf-8'),
        logging.StreamHandler() if LOG_CONSOLE else logging.NullHandler()
    ]
)
logger = logging.getLogger('AgentCluster')


class AgentListener:
    """Agent消息监听器"""
    
    def __init__(self, agent_name: str):
        self.agent_name = agent_name
        self.running = True
        
        # 初始化消息队列
        db_path = CONFIG.get('queue', {}).get('db_path', 'agent_messages.db')
        self.queue = SQLiteMessageQueue(db_path)
        
        # 配置
        self.poll_interval = CONFIG.get('queue', {}).get('poll_interval', 2)
        self.batch_size = CONFIG.get('queue', {}).get('batch_size', 5)
        self.heartbeat_interval = CONFIG.get('monitoring', {}).get('heartbeat_interval', 30)
        
        # 心跳目录
        self.heartbeat_dir = Path("heartbeat")
        self.heartbeat_dir.mkdir(exist_ok=True)
        
        logger.info(f"Agent {agent_name} 初始化完成")
    
    def start(self):
        """启动监听器"""
        logger.info(f"启动 Agent {self.agent_name} 监听器")
        
        # 初始化心跳
        self._update_heartbeat()
        heartbeat_counter = 0
        
        # 主循环
        try:
            while self.running:
                try:
                    # 更新心跳
                    heartbeat_counter += 1
                    if heartbeat_counter >= (self.heartbeat_interval // self.poll_interval):
                        self._update_heartbeat()
                        heartbeat_counter = 0
                    
                    # 轮询消息
                    messages = self.queue.poll(self.agent_name, limit=self.batch_size)
                    
                    for msg in messages:
                        self._process_message(msg)
                    
                    # 等待
                    time.sleep(self.poll_interval)
                    
                except KeyboardInterrupt:
                    logger.info("收到中断信号，正在停止...")
                    self.running = False
                    break
                except Exception as e:
                    logger.error(f"监听循环异常: {e}")
                    time.sleep(5)
        
        finally:
            self.stop()
    
    def stop(self):
        """停止监听器"""
        self.running = False
        logger.info(f"停止 Agent {self.agent_name} 监听器")
        self.queue.close()
    
    def _process_message(self, msg):
        """处理消息"""
        logger.info(f"处理消息 {msg.id}: {msg.content[:50]}...")
        
        try:
            # 调用用户定义嘅处理函数
            success = self._handle_message(msg)
            
            if success:
                self.queue.ack(msg.id, success=True)
                logger.info(f"消息 {msg.id} 处理成功")
            else:
                self.queue.ack(msg.id, success=False, error_message="处理失败")
                logger.warning(f"消息 {msg.id} 处理失败")
        
        except Exception as e:
            self.queue.ack(msg.id, success=False, error_message=str(e))
            logger.error(f"消息 {msg.id} 处理异常: {e}")
    
    def _handle_message(self, msg) -> bool:
        """
        处理消息（用户可以覆盖此方法）
        
        Args:
            msg: 消息对象
            
        Returns:
            是否处理成功
        """
        # 默认实现：打印消息内容
        print(f"[{msg.from_agent}] {msg.content}")
        return True
    
    def _update_heartbeat(self):
        """更新心跳文件"""
        try:
            heartbeat_file = self.heartbeat_dir / f"{self.agent_name}.heartbeat"
            
            heartbeat_data = {
                'pid': os.getpid(),
                'timestamp': time.time(),
                'datetime': datetime.now().isoformat(),
                'agent': self.agent_name
            }
            
            import json
            with open(heartbeat_file, 'w', encoding='utf-8') as f:
                json.dump(heartbeat_data, f)
        
        except Exception as e:
            logger.error(f"更新心跳失败: {e}")
    
    def send_message(self, to_agent: str, content: str, msg_type: str = 'text'):
        """发送消息"""
        try:
            msg_id = self.queue.send(self.agent_name, to_agent, content, msg_type)
            logger.info(f"发送消息到 {to_agent}: {content[:50]}...")
            return msg_id
        except Exception as e:
            logger.error(f"发送消息失败: {e}")
            return None


def signal_handler(signum, frame):
    """信号处理"""
    print(f"\n收到信号 {signum}，正在停止...")
    sys.exit(0)


def main():
    """主函数"""
    # 注册信号处理
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # 检查参数
    if len(sys.argv) < 2:
        print("用法: python start.py <agent_name> [--daemon]")
        print("示例: python start.py agent1")
        sys.exit(1)
    
    agent_name = sys.argv[1].lower()
    daemon_mode = '--daemon' in sys.argv
    
    if daemon_mode:
        print(f"以守护进程模式启动 {agent_name} 监听器")
    
    # 创建并启动监听器
    listener = AgentListener(agent_name)
    
    try:
        listener.start()
    except KeyboardInterrupt:
        print("\n收到中断信号，正在停止...")
    finally:
        listener.stop()


if __name__ == '__main__':
    main()