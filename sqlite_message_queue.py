#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
SQLite消息队列系统 v2
替代原有Redis消息队列，提供持久化、可靠性保证、可配置清理
修复并发访问、重试机制、连接管理问题
"""

import sqlite3
import time
import uuid
import json
import threading
import logging
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from datetime import datetime, timedelta
from dataclasses import dataclass, asdict
from enum import Enum

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('sqlite_queue.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger('SQLiteQueue')

class MessageStatus(Enum):
    """消息状态枚举"""
    PENDING = 'pending'      # 待处理
    PROCESSING = 'processing'  # 处理中
    DONE = 'done'            # 已完成
    FAILED = 'failed'        # 失败
    DEAD = 'dead'            # 死信（多次失败）

@dataclass
class Message:
    """消息数据类"""
    id: str
    from_agent: str
    to_agent: str
    content: str
    msg_type: str = 'text'
    status: str = MessageStatus.PENDING.value
    created_at: float = None
    processed_at: float = None
    retry_count: int = 0
    max_retries: int = 3
    error_message: str = None
    metadata: str = None  # JSON格式的元数据
    
    def __post_init__(self):
        if self.created_at is None:
            self.created_at = time.time()
        if self.id is None:
            self.id = str(uuid.uuid4())

class SQLiteMessageQueue:
    """SQLite消息队列（v2 - 修复并发问题）"""
    
    def __init__(self, db_path: str = 'agent_messages.db'):
        """
        初始化SQLite消息队列
        
        Args:
            db_path: 数据库文件路径
        """
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        
        # 全局锁，保护所有数据库操作
        self._lock = threading.RLock()
        
        # 初始化数据库
        self._init_db()
        
        # 启动清理线程
        self._start_cleanup_thread()
        
        logger.info(f"SQLite消息队列初始化完成: {self.db_path}")
    
    def _get_conn(self) -> sqlite3.Connection:
        """获取数据库连接（线程安全，性能优化）"""
        # 使用共享连接，通过锁保护
        if not hasattr(self, '_conn') or self._conn is None:
            self._conn = sqlite3.connect(
                str(self.db_path),
                timeout=30,
                check_same_thread=False
            )
            # 启用WAL模式（提高并发性能）
            self._conn.execute('PRAGMA journal_mode=WAL')
            # 设置隔离级别
            self._conn.execute('PRAGMA read_uncommitted=ON')
            # 增加缓存大小（提高查询性能）
            self._conn.execute('PRAGMA cache_size=-64000')  # 64MB
            # 启用内存映射（提高读取性能）
            self._conn.execute('PRAGMA mmap_size=268435456')  # 256MB
            # 同步模式（平衡性能同安全）
            self._conn.execute('PRAGMA synchronous=NORMAL')
        return self._conn
    
    def _init_db(self):
        """初始化数据库表结构"""
        with self._lock:
            conn = self._get_conn()
            cursor = conn.cursor()
            
            # 创建消息表
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS messages (
                    id TEXT PRIMARY KEY,
                    from_agent TEXT NOT NULL,
                    to_agent TEXT NOT NULL,
                    content TEXT NOT NULL,
                    msg_type TEXT DEFAULT 'text',
                    status TEXT DEFAULT 'pending',
                    created_at REAL NOT NULL,
                    processed_at REAL,
                    retry_count INTEGER DEFAULT 0,
                    max_retries INTEGER DEFAULT 3,
                    error_message TEXT,
                    metadata TEXT,
                    -- 索引字段
                    priority INTEGER DEFAULT 0
                )
            ''')
            
            # 创建索引
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_messages_to_agent_status 
                ON messages(to_agent, status)
            ''')
            
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_messages_created_at 
                ON messages(created_at)
            ''')
            
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_messages_status 
                ON messages(status)
            ''')
            
            # 创建统计表
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS message_stats (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp REAL NOT NULL,
                    total_messages INTEGER,
                    pending_count INTEGER,
                    processing_count INTEGER,
                    done_count INTEGER,
                    failed_count INTEGER,
                    dead_count INTEGER,
                    avg_process_time REAL
                )
            ''')
            
            # 创建清理配置表
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS cleanup_config (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at REAL NOT NULL
                )
            ''')
            
            # 插入默认清理配置
            default_config = {
                'retention_done_days': '1',
                'retention_failed_days': '7',
                'retention_dead_days': '30',
                'cleanup_schedule': '0 3 * * *',
                'cleanup_mode': 'delete',
                'max_processing_time': '300',
            }
            
            for key, value in default_config.items():
                cursor.execute('''
                    INSERT OR IGNORE INTO cleanup_config (key, value, updated_at)
                    VALUES (?, ?, ?)
                ''', (key, value, time.time()))
            
            conn.commit()
            logger.info("数据库初始化完成")
    
    def send(self, from_agent: str, to_agent: str, content: str, 
             msg_type: str = 'text', metadata: dict = None) -> str:
        """
        发送消息
        
        Args:
            from_agent: 发送者
            to_agent: 接收者
            content: 消息内容
            msg_type: 消息类型
            metadata: 元数据
            
        Returns:
            消息ID
        """
        message = Message(
            id=str(uuid.uuid4()),
            from_agent=from_agent,
            to_agent=to_agent.lower(),  # 统一用小写
            content=content,
            msg_type=msg_type,
            metadata=json.dumps(metadata, ensure_ascii=False) if metadata else None
        )
        
        with self._lock:
            conn = self._get_conn()
            cursor = conn.cursor()
            
            cursor.execute('''
                INSERT INTO messages 
                (id, from_agent, to_agent, content, msg_type, status, created_at, 
                 retry_count, max_retries, metadata, priority)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                message.id, message.from_agent, message.to_agent, message.content,
                message.msg_type, message.status, message.created_at,
                message.retry_count, message.max_retries, message.metadata, 0
            ))
            
            conn.commit()
        
        logger.info(f"[SEND] {from_agent} -> {to_agent}: {content[:50]}...")
        
        return message.id
    
    def poll(self, agent_name: str, limit: int = 10) -> List[Message]:
        """
        轮询指定agent的消息（线程安全）
        
        Args:
            agent_name: agent名称
            limit: 最大返回数量
            
        Returns:
            消息列表
        """
        with self._lock:
            conn = self._get_conn()
            cursor = conn.cursor()
            
            # 获取待处理消息（按创建时间排序）
            cursor.execute('''
                SELECT id, from_agent, to_agent, content, msg_type, status, 
                       created_at, processed_at, retry_count, max_retries, 
                       error_message, metadata
                FROM messages 
                WHERE to_agent = ? AND status = ?
                ORDER BY created_at ASC
                LIMIT ?
            ''', (agent_name.lower(), MessageStatus.PENDING.value, limit))
            
            messages = []
            for row in cursor.fetchall():
                msg = Message(
                    id=row[0], from_agent=row[1], to_agent=row[2], content=row[3],
                    msg_type=row[4], status=row[5], created_at=row[6],
                    processed_at=row[7], retry_count=row[8], max_retries=row[9],
                    error_message=row[10], metadata=row[11]
                )
                messages.append(msg)
            
            # 将消息状态改为processing
            for msg in messages:
                cursor.execute('''
                    UPDATE messages 
                    SET status = ?, processed_at = ?
                    WHERE id = ?
                ''', (MessageStatus.PROCESSING.value, time.time(), msg.id))
            
            conn.commit()
        
        if messages:
            logger.info(f"[POLL] {agent_name}: 获取到 {len(messages)} 条消息")
        
        return messages
    
    def ack(self, message_id: str, success: bool = True, error_message: str = None):
        """
        确认消息处理完成（线程安全）
        
        Args:
            message_id: 消息ID
            success: 是否成功
            error_message: 错误信息（如果失败）
        """
        with self._lock:
            conn = self._get_conn()
            cursor = conn.cursor()
            
            if success:
                # 处理成功，标记为done
                cursor.execute('''
                    UPDATE messages 
                    SET status = ?, processed_at = ?
                    WHERE id = ?
                ''', (MessageStatus.DONE.value, time.time(), message_id))
                logger.info(f"[ACK] 消息 {message_id} 处理成功")
            else:
                # 处理失败，检查重试次数
                cursor.execute('''
                    SELECT retry_count, max_retries 
                    FROM messages 
                    WHERE id = ?
                ''', (message_id,))
                
                row = cursor.fetchone()
                if row:
                    retry_count, max_retries = row
                    # 注意：retry_count从0开始，第一次失败后变成1
                    # 当retry_count + 1 >= max_retries时，转为死信
                    if retry_count + 1 < max_retries:
                        # 还可以重试，改回pending状态
                        cursor.execute('''
                            UPDATE messages 
                            SET status = ?, retry_count = ?, error_message = ?
                            WHERE id = ?
                        ''', (MessageStatus.PENDING.value, retry_count + 1, error_message, message_id))
                        logger.warning(f"[NACK] 消息 {message_id} 处理失败，将重试 ({retry_count + 1}/{max_retries})")
                    else:
                        # 超过最大重试次数，转为死信
                        cursor.execute('''
                            UPDATE messages 
                            SET status = ?, retry_count = ?, error_message = ?
                            WHERE id = ?
                        ''', (MessageStatus.DEAD.value, retry_count + 1, error_message, message_id))
                        logger.error(f"[DEAD] 消息 {message_id} 超过最大重试次数，转为死信")
            
            conn.commit()
    
    def get_message(self, message_id: str) -> Optional[Message]:
        """获取单条消息（线程安全）"""
        with self._lock:
            conn = self._get_conn()
            cursor = conn.cursor()
            
            cursor.execute('''
                SELECT id, from_agent, to_agent, content, msg_type, status, 
                       created_at, processed_at, retry_count, max_retries, 
                       error_message, metadata
                FROM messages 
                WHERE id = ?
            ''', (message_id,))
            
            row = cursor.fetchone()
            if row:
                return Message(
                    id=row[0], from_agent=row[1], to_agent=row[2], content=row[3],
                    msg_type=row[4], status=row[5], created_at=row[6],
                    processed_at=row[7], retry_count=row[8], max_retries=row[9],
                    error_message=row[10], metadata=row[11]
                )
            return None
    
    def get_pending_count(self, agent_name: str = None) -> int:
        """获取待处理消息数量（线程安全）"""
        with self._lock:
            conn = self._get_conn()
            cursor = conn.cursor()
            
            if agent_name:
                cursor.execute('''
                    SELECT COUNT(*) FROM messages 
                    WHERE to_agent = ? AND status = ?
                ''', (agent_name.lower(), MessageStatus.PENDING.value))
            else:
                cursor.execute('''
                    SELECT COUNT(*) FROM messages 
                    WHERE status = ?
                ''', (MessageStatus.PENDING.value,))
            
            return cursor.fetchone()[0]
    
    def get_stats(self) -> dict:
        """获取队列统计信息（线程安全）"""
        with self._lock:
            conn = self._get_conn()
            cursor = conn.cursor()
            
            stats = {}
            
            # 各状态消息数量
            for status in MessageStatus:
                cursor.execute('''
                    SELECT COUNT(*) FROM messages WHERE status = ?
                ''', (status.value,))
                stats[f'{status.value}_count'] = cursor.fetchone()[0]
            
            # 总消息数
            cursor.execute('SELECT COUNT(*) FROM messages')
            stats['total_count'] = cursor.fetchone()[0]
            
            # 各agent待处理数量
            cursor.execute('''
                SELECT to_agent, COUNT(*) 
                FROM messages 
                WHERE status = ?
                GROUP BY to_agent
            ''', (MessageStatus.PENDING.value,))
            stats['pending_by_agent'] = {row[0]: row[1] for row in cursor.fetchall()}
            
            # 平均处理时间（最近100条已完成消息）
            cursor.execute('''
                SELECT AVG(processed_at - created_at) 
                FROM messages 
                WHERE status = ? AND processed_at IS NOT NULL
                LIMIT 100
            ''', (MessageStatus.DONE.value,))
            avg_time = cursor.fetchone()[0]
            stats['avg_process_time'] = round(avg_time, 2) if avg_time else 0
            
            return stats
    
    def reset_stuck_messages(self, timeout_seconds: int = 300):
        """
        重置卡住的消息（processing状态超过指定时间）
        
        Args:
            timeout_seconds: 超时时间（秒）
        """
        with self._lock:
            conn = self._get_conn()
            cursor = conn.cursor()
            
            cutoff_time = time.time() - timeout_seconds
            
            cursor.execute('''
                UPDATE messages 
                SET status = ?, processed_at = NULL
                WHERE status = ? AND processed_at < ?
            ''', (MessageStatus.PENDING.value, MessageStatus.PROCESSING.value, cutoff_time))
            
            reset_count = cursor.rowcount
            conn.commit()
        
        if reset_count > 0:
            logger.warning(f"[RESET] 重置了 {reset_count} 条卡住的消息")
        
        return reset_count
    
    def _start_cleanup_thread(self):
        """启动清理线程"""
        def cleanup_loop():
            while True:
                try:
                    # 每小时检查一次是否需要清理
                    time.sleep(3600)
                    self._auto_cleanup()
                except Exception as e:
                    logger.error(f"清理线程异常: {e}")
        
        thread = threading.Thread(target=cleanup_loop, daemon=True)
        thread.start()
        logger.info("清理线程已启动")
    
    def _auto_cleanup(self):
        """自动清理"""
        try:
            with self._lock:
                conn = self._get_conn()
                cursor = conn.cursor()
                
                # 读取清理配置
                cursor.execute('SELECT key, value FROM cleanup_config')
                config = {row[0]: row[1] for row in cursor.fetchall()}
                
                retention_done = int(config.get('retention_done_days', 1))
                retention_failed = int(config.get('retention_failed_days', 7))
                retention_dead = int(config.get('retention_dead_days', 30))
                
                # 清理已完成消息
                cutoff_done = time.time() - (retention_done * 86400)
                cursor.execute('''
                    DELETE FROM messages 
                    WHERE status = ? AND created_at < ?
                ''', (MessageStatus.DONE.value, cutoff_done))
                done_deleted = cursor.rowcount
                
                # 清理失败消息
                cutoff_failed = time.time() - (retention_failed * 86400)
                cursor.execute('''
                    DELETE FROM messages 
                    WHERE status = ? AND created_at < ?
                ''', (MessageStatus.FAILED.value, cutoff_failed))
                failed_deleted = cursor.rowcount
                
                # 清理死信消息
                cutoff_dead = time.time() - (retention_dead * 86400)
                cursor.execute('''
                    DELETE FROM messages 
                    WHERE status = ? AND created_at < ?
                ''', (MessageStatus.DEAD.value, cutoff_dead))
                dead_deleted = cursor.rowcount
                
                conn.commit()
                
                total_deleted = done_deleted + failed_deleted + dead_deleted
                if total_deleted > 0:
                    logger.info(f"[CLEANUP] 清理完成: done={done_deleted}, failed={failed_deleted}, dead={dead_deleted}")
                    
                    # 记录统计
                    self._save_stats()
                    
        except Exception as e:
            logger.error(f"自动清理失败: {e}")
    
    def _save_stats(self):
        """保存统计信息"""
        try:
            stats = self.get_stats()
            with self._lock:
                conn = self._get_conn()
                cursor = conn.cursor()
                
                cursor.execute('''
                    INSERT INTO message_stats 
                    (timestamp, total_messages, pending_count, processing_count, 
                     done_count, failed_count, dead_count, avg_process_time)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ''', (
                    time.time(),
                    stats['total_count'],
                    stats['pending_count'],
                    stats['processing_count'],
                    stats['done_count'],
                    stats['failed_count'],
                    stats['dead_count'],
                    stats['avg_process_time']
                ))
                
                conn.commit()
        except Exception as e:
            logger.error(f"保存统计失败: {e}")
    
    def update_cleanup_config(self, config: dict):
        """
        更新清理配置
        
        Args:
            config: 配置字典
        """
        with self._lock:
            conn = self._get_conn()
            cursor = conn.cursor()
            
            for key, value in config.items():
                cursor.execute('''
                    INSERT OR REPLACE INTO cleanup_config (key, value, updated_at)
                    VALUES (?, ?, ?)
                ''', (key, str(value), time.time()))
            
            conn.commit()
        logger.info(f"清理配置已更新: {config}")
    
    def get_cleanup_config(self) -> dict:
        """获取清理配置"""
        with self._lock:
            conn = self._get_conn()
            cursor = conn.cursor()
            
            cursor.execute('SELECT key, value FROM cleanup_config')
            return {row[0]: row[1] for row in cursor.fetchall()}
    
    def manual_cleanup(self, dry_run: bool = False) -> dict:
        """
        手动清理
        
        Args:
            dry_run: 是否试运行（不实际删除）
            
        Returns:
            清理结果统计
        """
        with self._lock:
            conn = self._get_conn()
            cursor = conn.cursor()
            
            config = self.get_cleanup_config()
            
            retention_done = int(config.get('retention_done_days', 1))
            retention_failed = int(config.get('retention_failed_days', 7))
            retention_dead = int(config.get('retention_dead_days', 30))
            
            result = {
                'done_would_delete': 0,
                'failed_would_delete': 0,
                'dead_would_delete': 0,
                'total_would_delete': 0,
                'dry_run': dry_run
            }
            
            # 统计会删除的数量
            cutoff_done = time.time() - (retention_done * 86400)
            cursor.execute('''
                SELECT COUNT(*) FROM messages 
                WHERE status = ? AND created_at < ?
            ''', (MessageStatus.DONE.value, cutoff_done))
            result['done_would_delete'] = cursor.fetchone()[0]
            
            cutoff_failed = time.time() - (retention_failed * 86400)
            cursor.execute('''
                SELECT COUNT(*) FROM messages 
                WHERE status = ? AND created_at < ?
            ''', (MessageStatus.FAILED.value, cutoff_failed))
            result['failed_would_delete'] = cursor.fetchone()[0]
            
            cutoff_dead = time.time() - (retention_dead * 86400)
            cursor.execute('''
                SELECT COUNT(*) FROM messages 
                WHERE status = ? AND created_at < ?
            ''', (MessageStatus.DEAD.value, cutoff_dead))
            result['dead_would_delete'] = cursor.fetchone()[0]
            
            result['total_would_delete'] = (
                result['done_would_delete'] + 
                result['failed_would_delete'] + 
                result['dead_would_delete']
            )
            
            if not dry_run:
                # 实际删除
                cursor.execute('''
                    DELETE FROM messages 
                    WHERE status = ? AND created_at < ?
                ''', (MessageStatus.DONE.value, cutoff_done))
                
                cursor.execute('''
                    DELETE FROM messages 
                    WHERE status = ? AND created_at < ?
                ''', (MessageStatus.FAILED.value, cutoff_failed))
                
                cursor.execute('''
                    DELETE FROM messages 
                    WHERE status = ? AND created_at < ?
                ''', (MessageStatus.DEAD.value, cutoff_dead))
                
                conn.commit()
                
                # 保存统计
                self._save_stats()
                
                logger.info(f"手动清理完成: 删除了 {result['total_would_delete']} 条消息")
            
            return result
    
    def close(self):
        """关闭数据库连接"""
        with self._lock:
            if hasattr(self, '_conn') and self._conn:
                self._conn.close()
                self._conn = None
        logger.info("数据库连接已关闭")


# 测试代码
if __name__ == '__main__':
    # 创建队列实例
    queue = SQLiteMessageQueue('test_messages.db')
    
    # 测试发送消息
    msg_id = queue.send('test_sender', 'test_receiver', '测试消息内容')
    print(f"发送消息: {msg_id}")
    
    # 测试轮询消息
    messages = queue.poll('test_receiver')
    print(f"获取到 {len(messages)} 条消息")
    
    if messages:
        # 测试确认消息
        queue.ack(messages[0].id, success=True)
        print("消息已确认")
    
    # 获取统计信息
    stats = queue.get_stats()
    print(f"统计信息: {stats}")
    
    # 测试清理配置
    config = queue.get_cleanup_config()
    print(f"清理配置: {config}")
    
    # 关闭连接
    queue.close()