# RabbitMQ 通信模式学习 Demo

一个可运行的 Spring Boot + RabbitMQ 项目，落地 10 种 RabbitMQ 通信模式，并提供 Web 实时看板直观展示 **生产者 → MQ（交换机/队列）→ 消费者** 的完整流转。

设计文档见 [docs/spec.md](docs/spec.md)。

## 快速开始

环境要求：Docker（含 Compose）、JDK 21、Maven 3.9+。

```powershell
# 1. 启动 RabbitMQ（Docker）
docker compose up -d

# 2. 启动应用
mvn spring-boot:run
```

启动后访问：

| 地址 | 说明 |
| --- | --- |
| http://localhost:8080/ | Web 实时看板 |
| http://localhost:15672/ | RabbitMQ 管理台（admin / admin123） |

停止：`Ctrl+C` 停应用；`docker compose down` 停容器（保留数据），`docker compose down -v` 清空数据。

## 看板使用

1. 左侧选择一种通信模式，右侧画布显示该模式的交换机、队列、消费者拓扑。
2. 在发送区填写 payload / 路由键 / 数量等参数，点击「发送消息」，消息圆点会沿拓扑流动，事件流实时记录每一步。
3. 队列状态区每 2 秒刷新 Ready / Unacked / Consumers；消费者控制区可启停任意消费者，观察队列堆积与恢复消费。

## 10 种通信模式

| # | 模式 | 交换机 | 队列 / 绑定 | 观察点 |
| --- | --- | --- | --- | --- |
| 1 | Hello World | 默认 `""` | `demo.hello.queue` | 单生产者单消费者，消息立即消费 |
| 2 | Work Queue | 默认 `""` | `demo.work.queue` | 3 个 worker（prefetch=1，手动 ACK）轮流处理，每条耗时 1.2s |
| 3 | Publish/Subscribe | `demo.fanout` (fanout) | `demo.pubsub.email.queue`、`demo.pubsub.sms.queue` | 一条消息广播到两个队列 |
| 4 | Routing | `demo.direct` (direct) | `info` → info 队列 + all 队列；`error` → error 队列 + all 队列；`warning` → all 队列 | 按路由键精确匹配 |
| 5 | Topics | `demo.topic` (topic) | `order.#`、`*.pay`、`#` | `order.pay.success` / `user.pay` / `order.create` 匹配结果不同 |
| 6 | RPC | 默认 `""` | `demo.rpc.request.queue` | 同步等待服务端返回（超时 5s） |
| 7 | Publisher Confirms | `demo.confirms` (direct) | `confirm.ok` → `demo.confirms.queue` | 正常路由收到 ack；`NO_ROUTE` 场景触发 `312 NO_ROUTE` 退回 |
| 8 | Delayed | TTL + DLX | `demo.delay.wait.queue`（无消费者，TTL 到期死信转发）→ `demo.delay.dlx` → `demo.delay.target.queue` | 消息先等待再被消费 |
| 9 | Dead Letter | `demo.dl.business` → DLX `demo.dl.dlx` | 业务队列 nack(requeue=false) 后进入 `demo.dl.dead.queue` | 死信消费者打印死信原因 |
| 10 | Priority | 默认 `""` | `demo.priority.queue`（`x-max-priority=10`） | 先停止消费者、发送不同优先级消息再启动，高优先级先消费 |

说明：默认交换机模式下，路由键等于队列名。所有消息统一使用 JSON 信封（含 `traceId`、`pattern`、`routingKey`、`payload` 等），日志格式为 `[PATTERN][trace=xxx] PRODUCE/CONSUME ...`。

## REST API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/messages` | 发送消息，请求体见下 |
| GET | `/api/topology` | 10 种模式的拓扑与表单元数据 |
| GET | `/api/status` | 队列 Ready/Unacked/Consumers 与消费者运行状态 |
| POST | `/api/consumers/{pattern}/{name}/start` | 启动消费者 |
| POST | `/api/consumers/{pattern}/{name}/stop` | 停止消费者 |
| GET | `/api/events` | SSE 事件流（事件名 `message-event`） |
| GET | `/api/events/history` | 最近 200 条事件 |

发送示例：

```powershell
# 普通消息
curl.exe -X POST http://localhost:8080/api/messages -H "Content-Type: application/json" -d '{"pattern":"TOPICS","routingKey":"user.pay","payload":"hello"}'

# RPC（同步返回 reply）
curl.exe -X POST http://localhost:8080/api/messages -H "Content-Type: application/json" -d '{"pattern":"RPC","payload":"hello rpc"}'

# Confirms 不可路由场景
curl.exe -X POST http://localhost:8080/api/messages -H "Content-Type: application/json" -d '{"pattern":"CONFIRMS","scenario":"NO_ROUTE","payload":"test"}'

# 延迟 3 秒
curl.exe -X POST http://localhost:8080/api/messages -H "Content-Type: application/json" -d '{"pattern":"DELAYED","delayMs":3000,"payload":"delayed"}'
```

`pattern` 取值：`HELLO_WORLD`、`WORK_QUEUE`、`PUB_SUB`、`ROUTING`、`TOPICS`、`RPC`、`CONFIRMS`、`DELAYED`、`DEAD_LETTER`、`PRIORITY`。

## 项目结构

```
├── docker-compose.yml            # RabbitMQ 4.1 + management
├── docs/spec.md                  # 设计规格
├── src/main/java/com/example/rabbitmq/
│   ├── config/                   # RabbitMqConfig（JSON 序列化/RabbitTemplate）、TopologyConfig（全部拓扑声明）
│   ├── common/                   # 消息信封、事件总线、消费者注册表、发送接口
│   ├── patterns/                 # 10 种模式的 Sender 与 Consumer
│   └── api/                      # REST / SSE 控制器
└── src/main/resources/
    ├── application.yml
    └── static/                   # 看板前端 index.html / app.js / style.css
```

## 说明

- Ready / Consumers 指标通过 AMQP passive declare 实时获取；Unacked 来自 Management HTTP API（RabbitMQ 默认约 5 秒统计延迟）。
- 延迟队列使用 TTL + 死信交换机实现，不依赖 `rabbitmq_delayed_message_exchange` 插件。
