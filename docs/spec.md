# RabbitMQ 通信模式学习与可视化 Demo — Spec

## 1. 背景与目标

通过一个可运行的 Spring Boot 项目 + Docker 中的 RabbitMQ，把 RabbitMQ 的主流通信方式全部落地，并能直观看到 **生产者 → MQ（交换机/队列）→ 消费者** 的完整流转。

核心目标：

1. 一套 `docker compose up` 启动 RabbitMQ，`mvn spring-boot:run` 启动应用即可学习。
2. 覆盖 10 种通信模式，每种模式有独立的生产者入口、消费者、清晰日志与可观察现象。
3. 提供一个 Web 实时看板，可手动发消息、启停消费者，并以动画 + 事件流的方式看到消息经过的每个节点。
4. 代码按模式分包，结构清晰、注释充分，适合作为学习材料。

## 2. 技术栈

| 组件 | 选型 | 版本 |
| --- | --- | --- |
| 语言 | Java | 21（本机已装 Temurin 21） |
| 框架 | Spring Boot + Spring AMQP | 3.5.x |
| 构建 | Maven | 3.9.x（本机已装） |
| 消息中间件 | RabbitMQ（含 management 插件） | 镜像 `rabbitmq:4.1-management`（本机已有镜像） |
| 容器 | Docker + Docker Compose | 本机 Docker 29 / Compose v5 |
| 前端看板 | 原生 HTML + CSS + JS（无构建步骤），SSE 实时推送 | 由 Spring Boot 静态资源托管 |

不引入前端框架、数据库、注册中心等无关组件。

## 3. 系统架构

```
┌───────────────────────────── Docker Compose ─────────────────────────────┐
│                                                                          │
│  ┌────────────────────┐        ┌──────────────────────────────────────┐  │
│  │ rabbitmq:4-management│◄─────►│ Spring Boot App (host :8080)         │  │
│  │  5672  AMQP          │        │                                      │  │
│  │  15672 管理台         │        │  REST API  /api/messages             │  │
│  └────────────────────┘        │  SSE       /api/events               │  │
│                                  │  生产者(按模式) 消费者(按模式)        │  │
│                                  │  事件总线 EventBus ──► SSE 推送       │  │
│                                  │  静态看板  /  (dashboard)             │  │
│                                  └──────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────────────────┘
```

- RabbitMQ 在 Docker 中运行，暴露 `5672`（AMQP）与 `15672`（管理台，账号 `admin/admin123`）。
- Spring Boot 运行在宿主机（也可选容器化，本期默认宿主机运行，便于热调试）。
- 应用内所有生产/消费动作都会产生结构化事件，经 `EventBus` 推送给 SSE 订阅者，驱动看板动画；同时写入日志。

## 4. 目录结构

```
rabbitmq-test/
├── docker-compose.yml
├── pom.xml
├── docs/
│   └── spec.md                 # 本文件
├── src/main/java/com/example/rabbitmq/
│   ├── RabbitmqDemoApplication.java
│   ├── config/
│   │   ├── RabbitMqConfig.java        # 连接、序列化(JSON)、全局常量
│   │   └── TopologyConfig.java        # 所有交换机/队列/绑定声明（各模式统一在此）
│   ├── common/
│   │   ├── MessageEnvelope.java       # 统一消息信封
│   │   ├── PatternType.java           # 模式枚举
│   │   ├── EventBus.java              # 内存事件总线 + SSE 推送
│   │   └── TraceContext.java          # traceId 生成/透传
│   ├── api/
│   │   ├── MessageController.java     # REST：发送消息/查询状态
│   │   └── EventController.java       # SSE：/api/events
│   ├── patterns/
│   │   ├── helloworld/                # 1. 简单队列
│   │   ├── workqueue/                 # 2. 工作队列
│   │   ├── pubsub/                    # 3. 发布订阅 fanout
│   │   ├── routing/                   # 4. 路由 direct
│   │   ├── topics/                    # 5. 主题 topic
│   │   ├── rpc/                       # 6. RPC 请求/响应
│   │   ├── confirms/                  # 7. Publisher Confirms / Returns
│   │   ├── delayed/                   # 8. 延迟队列 (TTL + DLX)
│   │   ├── deadletter/                # 9. 死信队列
│   │   └── priority/                  # 10. 优先级队列
│   └── dashboard/                     # (可选) 看板控制器
└── src/main/resources/
    ├── application.yml
    └── static/
        ├── index.html
        ├── app.js
        └── style.css
```

## 5. 统一约定

### 5.1 消息信封 MessageEnvelope

所有模式发送的消息统一包装为 JSON：

```json
{
  "messageId": "uuid",
  "traceId": "uuid",
  "pattern": "WORK_QUEUE",
  "routingKey": "work.task",
  "payload": "实际业务内容",
  "producer": "dashboard",
  "createdAt": "2026-12-31T12:00:00+08:00"
}
```

- `traceId` 贯穿生产者日志 → MQ → 消费者日志 → 看板事件。
- 消息以 JSON 序列化（`Jackson2JsonMessageConverter`），消费者统一接收 `MessageEnvelope`。

### 5.2 事件模型（SSE）

`EventBus` 向后端推送的事件类型：

| type | 触发点 | 关键字段 |
| --- | --- | --- |
| `produced` | 生产者发送成功 | traceId, pattern, exchange, routingKey, queue(s), payload |
| `consumed` | 消费者处理完成 | traceId, pattern, queue, consumerName, durationMs |
| `nacked` | 消费者拒绝/异常 | traceId, queue, reason |
| `deadLettered` | 消息进入死信队列 | traceId, fromQueue, dlx, dlq |
| `delayed` | 消息进入延迟队列等待 | traceId, queue, delayMs |
| `confirmed` | Publisher Confirm 收到 ack/nack | traceId, ack, cause |
| `returned` | mandatory 消息无法路由被退回 | traceId, replyCode, replyText |
| `rpcReply` | RPC 收到响应 | traceId, correlationId, reply |
| `consumerState` | 消费者启停 | pattern, consumerName, running |
| `log` | 普通文本日志（可选） | level, message |

SSE 端点：`GET /api/events`，`text/event-stream`，事件名 `message-event`，数据为上述 JSON。连接建立时先推送一次当前各模式消费者状态快照。

### 5.3 日志格式

```
[WORK_QUEUE][trace=ab12cd34] PRODUCE queue=work.queue payload=task-1
[WORK_QUEUE][trace=ab12cd34] CONSUME queue=work.queue consumer=worker-1 duration=1500ms
```

## 6. 通信模式详细设计

所有交换机/队列由 `TopologyConfig` 启动时声明（`Declarables`），带 `x-dead-letter-*` 等参数的队列一并声明。每种模式的消费者默认自动启动，可在看板启停。

### 6.1 Hello World（简单队列）

- 交换机：默认交换机 `""`（direct）
- 队列：`demo.hello.queue`
- 路由键：`demo.hello.queue`（默认交换机按队列名路由）
- 生产者：发送 1 条文本消息。
- 消费者：单消费者，打印消息。
- 观察点：管理台 Queues 中出现 `demo.hello.queue`，消息被立即消费（Ready 0，Total 短暂为 1）。

### 6.2 Work Queue（工作/任务队列）

- 队列：`demo.work.queue`（持久化）
- 消费者：3 个（`worker-1/2/3`），`prefetch=1`，手动 ACK，每条消息模拟 1~2 秒耗时。
- 生产者：一次可发送 N 条任务。
- 观察点：消息在 3 个 worker 间轮询分发，慢消费者不会囤积消息；日志中可见不同 consumer 交替处理。

### 6.3 Publish / Subscribe（发布订阅 fanout）

- 交换机：`demo.fanout`（fanout）
- 队列：`demo.pubsub.email.queue`、`demo.pubsub.sms.queue`，均绑定该交换机（无需路由键）
- 生产者：发送 1 条消息，路由键忽略。
- 消费者：邮件服务、短信服务各 1 个。
- 观察点：一条消息被两个队列各复制一份，两个消费者都收到；管理台 Exchange 的 Bindings 可见 2 条绑定。

### 6.4 Routing（路由 direct）

- 交换机：`demo.direct`（direct）
- 队列与路由键：
  - `demo.routing.info.queue` ← `info`
  - `demo.routing.error.queue` ← `error`
  - `demo.routing.all.queue` ← `info`、`error`、`warning`
- 消费者：3 个队列各 1 个。
- 生产者：指定 routingKey（info / error / warning）。
- 观察点：`info` 进入 info 队列与 all 队列；`error` 进入 error 与 all；`warning` 只进入 all。

### 6.5 Topics（主题 topic）

- 交换机：`demo.topic`（topic）
- 队列与绑定：
  - `demo.topic.order.queue` ← `order.#`
  - `demo.topic.pay.queue` ← `*.pay`
  - `demo.topic.all.queue` ← `#`
- 生产者：输入形如 `order.pay.success`、`user.pay`、`order.create` 的路由键。
- 观察点：
  - `order.pay.success` → order + all
  - `user.pay` → pay + all
  - `order.create` → order + all

### 6.6 RPC（请求/响应）

- 请求队列：`demo.rpc.request.queue`
- 生产者（客户端）：发送请求时设置 `replyTo=amq.rabbitmq.reply-to`（Direct Reply-to）或临时回复队列，设置 `correlationId`，同步等待响应（超时 5s）。
- 消费者（服务端）：监听请求队列，计算（如 `payload` 转大写并拼接处理时间），通过 `replyTo` 返回，携带同一 `correlationId`。
- 观察点：看板发起 RPC 后显示请求 → 队列 → 服务端 → 响应返回客户端的完整链路；日志打印请求与响应耗时。

### 6.7 Publisher Confirms / Returns（可靠投递）

- 队列：`demo.confirms.queue`，绑定 `demo.confirms` direct 交换机，路由键 `confirm.ok`。
- 生产者：开启 `publisher-confirm-type=correlated` 与 `publisher-returns=true`，发送时设置 `mandatory=true`。
- 演示两种场景：
  1. 正常路由 `confirm.ok` → 收到 `ack` 事件。
  2. 故意使用不存在的路由键 `confirm.missing` → 收到 `returned` 事件 + `ack`（消息被退回）。
  3. 可选：向不存在交换机发送 → 触发 `nack`。
- 观察点：看板/日志出现 `confirmed(ack=true)`、`returned(replyCode=312,NO_ROUTE)`。

### 6.8 Delayed Message（延迟队列）

- 实现方式：TTL + 死信交换机（不依赖额外插件）。
  - 延迟队列 `demo.delay.wait.queue`：无消费者，消息带 `expiration`（或队列级 TTL），并配置 `x-dead-letter-exchange=demo.delay.dlx`、`x-dead-letter-routing-key=delay.fire`。
  - 死信交换机 `demo.delay.dlx`（direct）→ 目标队列 `demo.delay.target.queue`（路由键 `delay.fire`）→ 消费者。
- 生产者：发送消息并指定延迟毫秒数（如 5000ms）。
- 观察点：消息先在 `demo.delay.wait.queue` 停留（Ready 可见），到期后作为死信经 `demo.delay.dlx` 自动转入 `demo.delay.target.queue` 并被消费；消费时补发 `deadLettered` 事件（fromQueue=等待队列, dlx=`demo.delay.dlx`, dlq=目标队列），看板据此先播放「等待队列 → DLX → 目标队列」再播放「目标队列 → 消费者」。

### 6.9 Dead Letter Queue（死信队列）

- 业务交换机 `demo.dl.business`（direct）→ 业务队列 `demo.dl.business.queue`（绑定键 `dl.business`），参数：
  - `x-dead-letter-exchange=demo.dl.dlx`
  - `x-dead-letter-routing-key=dl.dead`
- 死信交换机 `demo.dl.dlx`（direct）→ 死信队列 `demo.dl.dead.queue`（绑定键 `dl.dead`）→ 死信消费者。
- 死信触发方式：消费失败——业务消费者手动 `basicNack(requeue=false)`（消息过期场景由 6.8 延迟队列演示）。
- 观察点：消息进入死信队列，`deadLettered` 事件推送，死信消费者打印死信原因（headers 中的 `x-death`）。

### 6.10 Priority Queue（优先级队列）

- 队列：`demo.priority.queue`，参数 `x-max-priority=10`。
- 生产者：发送带 `priority`（0~10）的消息，看板可批量发送一组不同优先级的消息。
- 消费者：手动 ACK，处理较慢（如 1s/条），便于观察顺序。
- 观察点：当多条消息同时在队列中等待时，高优先级消息先被消费；日志显示消费顺序。

## 7. Web 实时看板

地址：`http://localhost:8080/`

### 7.1 页面布局

```
┌─────────────────────────────────────────────────────────────────────┐
│  RabbitMQ 通信模式可视化看板        [MQ 管理台 ↗] [连接状态 ●]        │
├───────────────┬─────────────────────────────────────────────────────┤
│ 模式列表       │  流转画布（当前模式）                                 │
│ ● Hello World │   Producer ──► Exchange ──► Queue(s) ──► Consumer(s)  │
│ ● Work Queue  │   （消息以圆点动画沿连线移动，消费时高亮）             │
│ ● Pub/Sub     │                                                     │
│ ● Routing     │  发送区：路由键/延迟/优先级/条数 输入 + [发送] 按钮     │
│ ● Topics      │  消费者区：各消费者运行状态 + [启动/停止] 开关          │
│ ● RPC         │  队列区：各队列 Ready / Unacked 数量（定时轮询）       │
│ ● Confirms    │                                                     │
│ ● Delayed     │  事件流：按时间倒序的实时事件列表（traceId/时间/内容）  │
│ ● Dead Letter │                                                     │
│ ● Priority    │                                                     │
└───────────────┴─────────────────────────────────────────────────────┘
```

### 7.2 交互功能

1. **选择模式**：切换画布拓扑、发送表单字段、消费者列表。
2. **发送消息**：调用 `POST /api/messages`，表单随模式变化：
   - 通用：payload、发送条数
   - Routing/Topics：routingKey（Topics 提供示例快捷按钮）
   - RPC：payload 并同步展示响应结果
   - Confirms：选择「正常路由 / 不存在路由」
   - Delayed：延迟毫秒数
   - Dead Letter：触发方式固定为消费失败（NACK）
   - Priority：每条消息优先级（或按模板批量生成不同优先级）
3. **实时动画**：收到 SSE `produced` 事件后，消息圆点从 Producer 沿连线移动到对应 Exchange → Queue；同一 `traceId` 的 `consumed` 动画会等待消息到达队列后再沿 Queue → Consumer 播放，到达消费者时闪烁并显示耗时，保证“生产者 → 交换机 → 队列 → 消费者”的因果顺序；`nacked → deadLettered` 沿死信链路流动，死信消费者的 `consumed` 同样等待消息到达死信队列；`rpcReply` 在服务端 `consumed` 动画结束后再从 Consumer 返回 Producer；`confirmed / returned / delayed` 在消息到达交换机或队列后展示提示。
4. **事件流**：最近 200 条事件滚动展示，可按模式过滤；点击某条可按 traceId 高亮。
5. **队列状态**：每 2 秒轮询 `GET /api/status`，展示每个队列 Ready / Unacked / Consumers 数量（后端通过 RabbitMQ HTTP Management API 或 `RabbitAdmin.getQueueInfo` 获取）。
6. **消费者启停**：`POST /api/consumers/{pattern}/{name}`，看板按钮切换。

### 7.3 前端技术约束

- 纯静态 `index.html` + `app.js` + `style.css`，无 npm 构建。
- 拓扑布局用 SVG 或绝对定位 DOM 实现，连线动画用 CSS/requestAnimationFrame。
- 断线自动重连 SSE（`EventSource` 自带重连），顶部显示连接状态。

## 8. REST API 设计

统一前缀 `/api`，响应 `{ "code": 0, "message": "ok", "data": ... }`。

### 8.1 发送消息

`POST /api/messages`

请求体：

```json
{
  "pattern": "TOPICS",
  "routingKey": "order.pay.success",
  "payload": "hello",
  "count": 1,
  "priority": 5,
  "delayMs": 5000,
  "trigger": "NACK",
  "scenario": "NORMAL"
}
```

- 除 `pattern` 外均可选，后端按模式取默认值。
- `pattern` 取值：`HELLO_WORLD`、`WORK_QUEUE`、`PUB_SUB`、`ROUTING`、`TOPICS`、`RPC`、`CONFIRMS`、`DELAYED`、`DEAD_LETTER`、`PRIORITY`。
- RPC 模式同步返回服务端响应 `data.reply`；其他模式返回生成的 `traceId` 列表。

### 8.2 查询状态

`GET /api/status` → 返回各模式的拓扑与队列运行指标：

```json
{
  "queues": [
    { "name": "demo.work.queue", "ready": 2, "unacked": 3, "consumers": 3 }
  ],
  "consumers": [
    { "pattern": "WORK_QUEUE", "name": "worker-1", "running": true }
  ]
}
```

### 8.3 消费者启停

`POST /api/consumers/{pattern}/{consumerName}/start`
`POST /api/consumers/{pattern}/{consumerName}/stop`

### 8.4 SSE 事件流

`GET /api/events` → `text/event-stream`

### 8.5 拓扑元数据

`GET /api/topology` → 各模式的节点与连线定义（供前端画布渲染），以及发送表单的字段定义。

```json
{
  "patterns": [
    {
      "type": "ROUTING",
      "title": "Routing 路由",
      "description": "direct 交换机按路由键精确匹配队列",
      "nodes": [
        { "id": "producer", "kind": "producer", "name": "producer", "label": "生产者" },
        { "id": "exchange", "kind": "exchange", "name": "demo.direct", "label": "demo.direct" },
        { "id": "q:demo.routing.info.queue", "kind": "queue", "name": "demo.routing.info.queue", "label": "info 队列" },
        { "id": "c:info-consumer", "kind": "consumer", "name": "info-consumer", "label": "info-consumer" }
      ],
      "edges": [
        { "from": "producer", "to": "exchange", "label": "" },
        { "from": "exchange", "to": "q:demo.routing.info.queue", "label": "info" },
        { "from": "q:demo.routing.info.queue", "to": "c:info-consumer", "label": "" }
      ],
      "form": {
        "routingKeyOptions": ["info", "error", "warning"],
        "defaultRoutingKey": "info",
        "defaultPayload": "hello routing",
        "showCount": true,
        "showPriority": false,
        "showDelay": false,
        "showScenario": false,
        "showTrigger": false,
        "rpc": false
      }
    }
  ]
}
```

节点 `name` 与事件中的 `exchange` / `queues` / `queue` / `consumerName` 一一对应，看板据此匹配动画路径。
默认交换机模式（Hello World / Work Queue / Priority）不画 exchange 节点，`producer` 直连队列。

## 9. 配置（application.yml）

```yaml
server:
  port: 8080

spring:
  application:
    name: rabbitmq-demo
  rabbitmq:
    host: localhost
    port: 5672
    username: admin
    password: admin123
    virtual-host: /
    publisher-confirm-type: correlated
    publisher-returns: true
    template:
      reply-timeout: 5000
    listener:
      simple:
        acknowledge-mode: manual
        prefetch: 1
        default-requeue-rejected: false

rabbitmq:
  demo:
    management-url: http://localhost:15672
```

说明：

- 消费者默认手动 ACK；各模式消费者可通过 `Channel` 精确控制 ack/nack。
- RPC 客户端可使用 `RabbitTemplate.convertSendAndReceive` 或自定义回复监听，Spec 阶段采用 `Direct Reply-to` + `convertSendAndReceive`。

## 10. Docker Compose

```yaml
services:
  rabbitmq:
    image: rabbitmq:4.1-management
    container_name: rabbitmq-demo
    hostname: rabbitmq
    ports:
      - "5672:5672"
      - "15672:15672"
    environment:
      RABBITMQ_DEFAULT_USER: admin
      RABBITMQ_DEFAULT_PASS: admin123
    volumes:
      - rabbitmq_data:/var/lib/rabbitmq
    healthcheck:
      test: ["CMD", "rabbitmq-diagnostics", "-q", "ping"]
      interval: 10s
      timeout: 5s
      retries: 10

volumes:
  rabbitmq_data:
```

- 管理台：`http://localhost:15672`（admin / admin123）
- 启动：`docker compose up -d`，停止：`docker compose down`（保留数据），`down -v` 清空。

## 11. 验收标准

1. `docker compose up -d` 后 RabbitMQ 健康，`http://localhost:15672` 可登录，`docker ps` 可见容器。
2. `mvn spring-boot:run` 启动成功，所有交换机、队列、绑定在管理台可见。
3. 看板 `http://localhost:8080/` 可打开，10 个模式均可切换，SSE 连接状态正常。
4. 每种模式在看板发送消息后，日志与看板事件流均能看到 `produced → consumed`（及对应模式的特殊事件）完整链路，且与管理台行为一致：
   - Work Queue：3 个 worker 交替消费；
   - Pub/Sub：两个消费者各收到一份；
   - Routing：`info/error/warning` 路由结果符合 6.4；
   - Topics：`order.pay.success`、`user.pay`、`order.create` 路由结果符合 6.5；
   - RPC：同步返回处理结果；
   - Confirms：正常 ack，错误路由触发 return；
   - Delayed：延迟到期后消费；
   - Dead Letter：失败消息进入死信队列并被死信消费者消费；
   - Priority：高优先级先消费。
5. 看板可启动/停止消费者，停止后队列 Ready 增长，启动后恢复消费。
6. 项目 README 说明启动步骤与各模式操作方式（实现阶段补充）。

## 12. 非目标（范围外）

- 不涉及 RabbitMQ 集群、镜像队列、Shovel、Federation、Stream 等运维级特性。
- 不做用户认证、权限控制、持久化业务数据。
- 不引入延迟消息插件 `rabbitmq_delayed_message_exchange`（用 TTL + DLX 实现）。
- 不做多语言示例、不做压测与性能调优。

## 13. 实施里程碑

| 阶段 | 内容 |
| --- | --- |
| M1 | Docker Compose 启动 RabbitMQ；Spring Boot 工程骨架、依赖、配置、TopologyConfig 声明全部拓扑 |
| M2 | 实现 10 种模式的生产者与消费者，日志可验证 |
| M3 | REST API + SSE 事件总线 + 状态查询 |
| M4 | Web 实时看板（拓扑画布、发送表单、动画、事件流、消费者开关） |
| M5 | 联调验证全部模式 + 编写 README 使用说明 |
