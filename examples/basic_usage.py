#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Agent集群通讯系统 v2 - 使用示例

示例内容：
1. 基本使用 — 发送同接收消息
2. 批量处理 — 一次处理多条消息
3. 状态同步 — Agent之间共享状态
4. 监控统计 — 获取系统状态
"""

import os
import sys
import time
from pathlib import Path

# 添加当前目录到Python路径
sys.path.insert(0, str(Path(__file__).parent.parent))

from sqlite_message_queue import SQLiteMessageQueue


def example_basic_usage():
    """示例1：基本使用"""
    print("=" * 60)
    print("示例1：基本使用")
    print("=" * 60)
    
    # 创建消息队列
    queue = SQLiteMessageQueue("example_messages.db")
    
    # 发送消息
    print("\n1. 发送消息...")
    msg_id1 = queue.send("agent1", "agent2", "你好！")
    msg_id2 = queue.send("agent1", "agent2", "今日天气好好！")
    print(f"   发送消息1: {msg_id1}")
    print(f"   发送消息2: {msg_id2}")
    
    # 接收消息
    print("\n2. 接收消息...")
    messages = queue.poll("agent2", limit=10)
    print(f"   接收到 {len(messages)} 条消息")
    
    for msg in messages:
        print(f"   - 来自 {msg.from_agent}: {msg.content}")
        
        # 确认消息
        queue.ack(msg.id, success=True)
        print(f"     消息 {msg.id} 已确认")
    
    # 获取统计
    print("\n3. 获取统计...")
    stats = queue.get_stats()
    print(f"   总消息数: {stats['total_count']}")
    print(f"   待处理: {stats['pending_count']}")
    print(f"   已完成: {stats['done_count']}")
    
    # 清理
    queue.close()
    
    # 删除示例数据库
    if Path("example_messages.db").exists():
        Path("example_messages.db").unlink()
    
    print("\n✅ 示例1完成")


def example_batch_processing():
    """示例2：批量处理"""
    print("\n" + "=" * 60)
    print("示例2：批量处理")
    print("=" * 60)
    
    # 创建消息队列
    queue = SQLiteMessageQueue("example_messages.db")
    
    # 批量发送消息
    print("\n1. 批量发送消息...")
    msg_ids = []
    for i in range(10):
        msg_id = queue.send("agent1", "agent2", f"消息 {i+1}")
        msg_ids.append(msg_id)
    print(f"   发送了 {len(msg_ids)} 条消息")
    
    # 批量接收消息
    print("\n2. 批量接收消息...")
    messages = queue.poll("agent2", limit=5)  # 一次接收5条
    print(f"   接收到 {len(messages)} 条消息")
    
    # 批量确认
    print("\n3. 批量确认...")
    for msg in messages:
        queue.ack(msg.id, success=True)
    print(f"   确认了 {len(messages)} 条消息")
    
    # 再次接收
    print("\n4. 再次接收...")
    messages = queue.poll("agent2", limit=5)
    print(f"   接收到 {len(messages)} 条消息")
    
    for msg in messages:
        queue.ack(msg.id, success=True)
    
    # 获取统计
    print("\n5. 获取统计...")
    stats = queue.get_stats()
    print(f"   总消息数: {stats['total_count']}")
    print(f"   已完成: {stats['done_count']}")
    
    # 清理
    queue.close()
    
    # 删除示例数据库
    if Path("example_messages.db").exists():
        Path("example_messages.db").unlink()
    
    print("\n✅ 示例2完成")


def example_error_handling():
    """示例3：错误处理"""
    print("\n" + "=" * 60)
    print("示例3：错误处理")
    print("=" * 60)
    
    # 创建消息队列
    queue = SQLiteMessageQueue("example_messages.db")
    
    # 发送消息
    print("\n1. 发送消息...")
    msg_id = queue.send("agent1", "agent2", "测试消息")
    print(f"   发送消息: {msg_id}")
    
    # 模拟处理失败
    print("\n2. 模拟处理失败...")
    messages = queue.poll("agent2", limit=1)
    if messages:
        msg = messages[0]
        
        # 第一次失败
        queue.ack(msg.id, success=False, error_message="第一次失败")
        print(f"   消息 {msg.id} 第一次失败")
        
        # 第二次失败
        messages = queue.poll("agent2", limit=1)
        if messages:
            queue.ack(messages[0].id, success=False, error_message="第二次失败")
            print(f"   消息 {msg.id} 第二次失败")
        
        # 第三次失败（转为死信）
        messages = queue.poll("agent2", limit=1)
        if messages:
            queue.ack(messages[0].id, success=False, error_message="第三次失败")
            print(f"   消息 {msg.id} 第三次失败，转为死信")
    
    # 获取统计
    print("\n3. 获取统计...")
    stats = queue.get_stats()
    print(f"   失败: {stats['failed_count']}")
    print(f"   死信: {stats['dead_count']}")
    
    # 清理
    queue.close()
    
    # 删除示例数据库
    if Path("example_messages.db").exists():
        Path("example_messages.db").unlink()
    
    print("\n✅ 示例3完成")


def example_stuck_messages():
    """示例4：卡住消息处理"""
    print("\n" + "=" * 60)
    print("示例4：卡住消息处理")
    print("=" * 60)
    
    # 创建消息队列
    queue = SQLiteMessageQueue("example_messages.db")
    
    # 发送消息
    print("\n1. 发送消息...")
    msg_id = queue.send("agent1", "agent2", "测试消息")
    print(f"   发送消息: {msg_id}")
    
    # 接收消息（标记为processing）
    print("\n2. 接收消息...")
    messages = queue.poll("agent2", limit=1)
    if messages:
        print(f"   消息 {messages[0].id} 状态: {messages[0].status}")
    
    # 模拟卡住（修改processed_at时间）
    print("\n3. 模拟卡住...")
    import sqlite3
    conn = sqlite3.connect("example_messages.db")
    cursor = conn.cursor()
    
    # 将processed_at设置为很久以前
    old_time = time.time() - 600  # 10分钟前
    cursor.execute('''
        UPDATE messages 
        SET processed_at = ?
        WHERE id = ?
    ''', (old_time, msg_id))
    conn.commit()
    conn.close()
    
    # 重置卡住消息
    print("\n4. 重置卡住消息...")
    reset_count = queue.reset_stuck_messages(timeout_seconds=300)
    print(f"   重置了 {reset_count} 条消息")
    
    # 检查消息状态
    print("\n5. 检查消息状态...")
    msg = queue.get_message(msg_id)
    if msg:
        print(f"   消息 {msg.id} 状态: {msg.status}")
    
    # 清理
    queue.close()
    
    # 删除示例数据库
    if Path("example_messages.db").exists():
        Path("example_messages.db").unlink()
    
    print("\n✅ 示例4完成")


def main():
    """主函数"""
    print("Agent集群通讯系统 v2 - 使用示例")
    print()
    
    try:
        example_basic_usage()
        example_batch_processing()
        example_error_handling()
        example_stuck_messages()
        
        print("\n" + "=" * 60)
        print("所有示例完成！")
        print("=" * 60)
    
    except Exception as e:
        print(f"\n❌ 示例执行失败: {e}")
        import traceback
        traceback.print_exc()


if __name__ == '__main__':
    main()