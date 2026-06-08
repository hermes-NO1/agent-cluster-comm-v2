#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Agent集群通讯系统 v2 - 单元测试
"""

import os
import sys
import time
import unittest
from pathlib import Path

# 添加当前目录到Python路径
sys.path.insert(0, str(Path(__file__).parent.parent))

from sqlite_message_queue import SQLiteMessageQueue, MessageStatus


class TestSQLiteMessageQueue(unittest.TestCase):
    """SQLite消息队列测试"""
    
    def setUp(self):
        """测试前准备"""
        self.db_path = "test_messages.db"
        self.queue = SQLiteMessageQueue(self.db_path)
    
    def tearDown(self):
        """测试后清理"""
        self.queue.close()
        if Path(self.db_path).exists():
            Path(self.db_path).unlink()
    
    def test_send_message(self):
        """测试发送消息"""
        msg_id = self.queue.send("agent1", "agent2", "测试消息")
        self.assertIsNotNone(msg_id)
        self.assertIsInstance(msg_id, str)
    
    def test_poll_messages(self):
        """测试轮询消息"""
        # 发送消息
        self.queue.send("agent1", "agent2", "消息1")
        self.queue.send("agent1", "agent2", "消息2")
        
        # 轮询消息
        messages = self.queue.poll("agent2", limit=10)
        self.assertEqual(len(messages), 2)
        
        # 检查消息内容
        self.assertEqual(messages[0].content, "消息1")
        self.assertEqual(messages[1].content, "消息2")
    
    def test_ack_success(self):
        """测试确认成功"""
        # 发送消息
        msg_id = self.queue.send("agent1", "agent2", "测试消息")
        
        # 轮询消息
        messages = self.queue.poll("agent2", limit=1)
        self.assertEqual(len(messages), 1)
        
        # 确认成功
        self.queue.ack(messages[0].id, success=True)
        
        # 检查消息状态
        msg = self.queue.get_message(msg_id)
        self.assertEqual(msg.status, MessageStatus.DONE.value)
    
    def test_ack_failure(self):
        """测试确认失败"""
        # 发送消息
        msg_id = self.queue.send("agent1", "agent2", "测试消息")
        
        # 轮询消息
        messages = self.queue.poll("agent2", limit=1)
        self.assertEqual(len(messages), 1)
        
        # 确认失败
        self.queue.ack(messages[0].id, success=False, error_message="测试失败")
        
        # 检查消息状态（应该重试）
        msg = self.queue.get_message(msg_id)
        self.assertEqual(msg.status, MessageStatus.PENDING.value)
        self.assertEqual(msg.retry_count, 1)
    
    def test_retry_mechanism(self):
        """测试重试机制"""
        # 发送消息
        msg_id = self.queue.send("agent1", "agent2", "测试消息")
        
        # 模拟3次失败
        for i in range(3):
            messages = self.queue.poll("agent2", limit=1)
            if messages:
                self.queue.ack(messages[0].id, success=False, error_message=f"失败 {i+1}")
        
        # 检查消息状态（应该转为死信）
        msg = self.queue.get_message(msg_id)
        self.assertEqual(msg.status, MessageStatus.DEAD.value)
        self.assertEqual(msg.retry_count, 3)
    
    def test_get_stats(self):
        """测试获取统计"""
        # 发送消息
        self.queue.send("agent1", "agent2", "消息1")
        self.queue.send("agent1", "agent2", "消息2")
        
        # 获取统计
        stats = self.queue.get_stats()
        
        self.assertEqual(stats['total_count'], 2)
        self.assertEqual(stats['pending_count'], 2)
        self.assertEqual(stats['done_count'], 0)
        self.assertEqual(stats['failed_count'], 0)
        self.assertEqual(stats['dead_count'], 0)
    
    def test_reset_stuck_messages(self):
        """测试重置卡住消息"""
        # 发送消息
        msg_id = self.queue.send("agent1", "agent2", "测试消息")
        
        # 轮询消息（标记为processing）
        messages = self.queue.poll("agent2", limit=1)
        self.assertEqual(len(messages), 1)
        
        # 模拟卡住（修改processed_at时间）
        import sqlite3
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        old_time = time.time() - 600  # 10分钟前
        cursor.execute('''
            UPDATE messages 
            SET processed_at = ?
            WHERE id = ?
        ''', (old_time, msg_id))
        conn.commit()
        conn.close()
        
        # 重置卡住消息
        reset_count = self.queue.reset_stuck_messages(timeout_seconds=300)
        self.assertEqual(reset_count, 1)
        
        # 检查消息状态
        msg = self.queue.get_message(msg_id)
        self.assertEqual(msg.status, MessageStatus.PENDING.value)
    
    def test_pending_count(self):
        """测试待处理消息数量"""
        # 发送消息
        self.queue.send("agent1", "agent2", "消息1")
        self.queue.send("agent1", "agent2", "消息2")
        self.queue.send("agent1", "agent3", "消息3")
        
        # 检查待处理数量
        self.assertEqual(self.queue.get_pending_count("agent2"), 2)
        self.assertEqual(self.queue.get_pending_count("agent3"), 1)
        self.assertEqual(self.queue.get_pending_count(), 3)
    
    def test_message_fields(self):
        """测试消息字段"""
        # 发送消息
        msg_id = self.queue.send("agent1", "agent2", "测试消息", msg_type="text")
        
        # 获取消息
        msg = self.queue.get_message(msg_id)
        
        self.assertEqual(msg.id, msg_id)
        self.assertEqual(msg.from_agent, "agent1")
        self.assertEqual(msg.to_agent, "agent2")
        self.assertEqual(msg.content, "测试消息")
        self.assertEqual(msg.msg_type, "text")
        self.assertEqual(msg.status, MessageStatus.PENDING.value)
        self.assertEqual(msg.retry_count, 0)
        self.assertEqual(msg.max_retries, 3)
        self.assertIsNone(msg.error_message)
    
    def test_concurrent_access(self):
        """测试并发访问"""
        import threading
        
        results = []
        
        def send_messages():
            for i in range(10):
                self.queue.send("agent1", "agent2", f"消息 {i}")
                results.append(i)
        
        # 创建多个线程
        threads = []
        for i in range(3):
            thread = threading.Thread(target=send_messages)
            threads.append(thread)
            thread.start()
        
        # 等待所有线程完成
        for thread in threads:
            thread.join()
        
        # 检查消息数量
        stats = self.queue.get_stats()
        self.assertEqual(stats['total_count'], 30)
    
    def test_large_message(self):
        """测试大消息"""
        # 发送大消息
        large_content = "x" * 10000
        msg_id = self.queue.send("agent1", "agent2", large_content)
        
        # 获取消息
        msg = self.queue.get_message(msg_id)
        self.assertEqual(msg.content, large_content)
    
    def test_empty_message(self):
        """测试空消息"""
        # 发送空消息
        msg_id = self.queue.send("agent1", "agent2", "")
        
        # 获取消息
        msg = self.queue.get_message(msg_id)
        self.assertEqual(msg.content, "")


if __name__ == '__main__':
    unittest.main()