"""广播中间件仿真包。

模块划分：
- protocol:  线上帧（操作 / 撤回 / 进度确认 / 快照 / 重建通知）及 JSON 序列化
- sim:       虚拟时钟与可断链、可乱序的网络模型
- broker:    广播代理（日志、压缩、每客户端投递代理 DeliveryAgent）
- receiver:  接收器（业务状态、撤回先到处理、崩溃恢复、视图重建判定）
- scenarios: 场景与恢复指标采集
"""

from .broker import Broker, DeliveryAgent
from .receiver import Receiver, SimulatedCrash
from .sim import Network, Sim

__all__ = [
    "Broker",
    "DeliveryAgent",
    "Receiver",
    "SimulatedCrash",
    "Network",
    "Sim",
]
