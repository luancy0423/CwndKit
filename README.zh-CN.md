# CwndKit

CwndKit 为 HTTP 和 LLM 批处理提供自适应并发、重试预算和 SQLite 请求记账。同一配额组下的模型共享账户窗口，每个模型还维护自己的窗口。SSE 从发出请求到消费结束一直占用槽位。

## 快速运行

需要 Python 3.11 或以上版本。在仓库目录激活虚拟环境后执行：

```sh
python -m pip install .
cwndkit demo
```

demo 在本机启动模拟服务并运行 180 个任务。输出中的 curve 按时间记录窗口值和调整原因。healthy backlog 表示队列积压时探索容量，concurrency 表示上游明确报告并发限流，probe completed 表示冷却后的试探请求完成。

## 运行自己的批次

在一个终端运行 `cwndkit mock`。另一个终端执行：

```sh
cwndkit init
cwndkit run examples/jobs.jsonl
cwndkit status
cwndkit recover examples/jobs.jsonl
cwndkit diagnose --out diagnostics.json
```

把任务写成每行一个 JSON 对象。每个任务保留稳定 id，重启后提交同一文件。SDK 在本次调用返回正文，CLI 默认输出状态和元数据。显式传入 --include-data 后，CLI 才向标准输出写入正文。需要重启后读取正文时，将配置中的 retain_results 设为 true。妥善保管输入清单、标准输出和开启正文存储的数据库。

单进程使用 AdaptiveClient，多进程连接同一个本地 broker。已有异步调用通过 operation 参数接入，自定义验证通过 validate 接入。Python 和 Node 的共享调度示例可直接运行：

```sh
python examples/sdk.py
python examples/processes.py --node
python examples/recovery.py
```

预算按实际尝试预留。进程发出请求后退出，远端可能继续执行。恢复时该请求标为 unknown。检查上游凭据、请求 ID 和账单记录后，再决定是否授权替代请求。

[接口和命令](docs/interfaces.md) · [参数与算法](docs/controller.md) · [错误、流式语义与恢复](docs/semantics.md) · [实测基准](benchmarks/README.md) · [发布操作](docs/release.md)
