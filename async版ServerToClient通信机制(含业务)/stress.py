import asyncio
import websockets
import json
import uuid

async def virtual_device(device_id: str):
    uri = "ws://8.137.59.223:8888"
    try:
        async with websockets.connect(uri) as ws:
            print(f"{device_id} 已连接")
            while True:
                # 心跳
                await ws.send(json.dumps({"type":"heartbeat","device_id":device_id}))
                ack = await ws.recv()
                # 上报数据
                msg_id = str(uuid.uuid4())
                await ws.send(json.dumps({
                    "type":"status_report",
                    "device_id":device_id,
                    "msg_id": msg_id
                }))
                await ws.recv()
                await asyncio.sleep(1)
    except Exception as e:
        print(f"{device_id} 断开: {e}")

async def main(count: int):
    tasks = [virtual_device(f"dev-{i}") for i in range(count)]
    await asyncio.gather(*tasks)

if __name__ == "__main__":
    # 修改这个数字，控制并发设备数量
    asyncio.run(main(20))
