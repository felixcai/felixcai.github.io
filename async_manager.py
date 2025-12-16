import asyncio
import sys
from concurrent.futures import ThreadPoolExecutor

# 这是一个模拟的耗时异步任务
async def heavy_work_task(task_id: str, duration: int):
    print(f"[任务 {task_id}] 开始执行 (预计耗时 {duration} 秒)...")
    try:
        # 模拟耗时操作，期间让出控制权，让其他任务得以并发运行
        await asyncio.sleep(duration)
        print(f"[任务 {task_id}] -> 完成 ✅")
    except asyncio.CancelledError:
        print(f"[任务 {task_id}] 被取消 ❌")

# 处理用户输入的循环
async def input_loop(queue: asyncio.Queue):
    loop = asyncio.get_running_loop()
    print("系统已启动。请输入指令格式: 'task_name duration' (例如: download 5)")
    print("输入 'exit' 退出程序。")
    
    with ThreadPoolExecutor() as executor:
        while True:
            # input() 是阻塞的，必须放在线程池中运行，否则会卡死整个 asyncio 循环
            user_input = await loop.run_in_executor(executor, input, "等待指令 >>> ")
            await queue.put(user_input.strip())
            if user_input.strip() == "exit":
                break

# 消费者：监听指令并动态创建任务
async def command_dispatcher(queue: asyncio.Queue):
    while True:
        # 等待队列中的新指令
        command = await queue.get()
        
        if command == "exit":
            print("收到退出指令，停止调度器...")
            queue.task_done()
            break
            
        try:
            # 简单解析指令，假设格式为 "名称 时间"
            parts = command.split()
            if len(parts) >= 2:
                name = parts[0]
                duration = int(parts[1])
                
                # 关键点：asyncio.create_task 会将协程封装为 Task 并立即加入事件循环调度
                # 这使得它能够与主循环和其他任务并发执行，不需要等待它完成
                asyncio.create_task(heavy_work_task(name, duration))
                print(f"-> 已动态添加任务: {name}")
            else:
                print("-> 指令格式错误，请使用: '名称 时间'")
        except ValueError:
            print("-> 时间参数必须是整数")
        except Exception as e:
            print(f"-> 发生错误: {e}")
            
        queue.task_done()

async def main():
    # 创建一个队列用于在输入线程和调度协程之间传递消息
    queue = asyncio.Queue()
    
    # 启动指令分发器 (作为一个后台任务运行)
    dispatcher_task = asyncio.create_task(command_dispatcher(queue))
    
    # 启动输入监听 (这也是一个并发任务，但在内部使用了线程避免阻塞)
    input_task = asyncio.create_task(input_loop(queue))
    
    # 等待输入任务结束 (即用户输入 exit)
    await input_task
    
    # 等待队列处理完毕
    await queue.join()
    
    # 可以在这里做一些清理工作
    print("主程序即将退出...")

if __name__ == "__main__":
    try:
        # 启动异步主函数
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n程序被强制中断")
