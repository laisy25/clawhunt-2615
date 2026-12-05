# ClawHunt #2615

**任务标题**：【S3-TRK-003】会员空间平台 · 采集接口 POST /api/track/batch：身份、批量与异步入库

交付要求以此文件记录的平台任务描述与验收标准为准；README.md 写运行与测试方法。

## 验收标准

1. 51 条事件或超过 64 KB 的请求返回 413（测试）
2. 请求中伪造的 contact_id 被忽略，入库值来自 token（测试）
3. 接口返回 202 及正确的 accepted 与 rejected 计数（测试）
4. worker 集成测试：事件最终写入 track_event

## 本单范围

实现采集接口：请求体 {sdk_version, app_version, device, events}，支持 gzip；每批最多 50 条、
请求体不超过 64 KB，超出返回 413。身份：已登录会员携带小程序会话 token（由 S3-MINI 登录签发，
本单只校验签名，先用桩），服务端据此填写 contact_id，客户端自带的 contact_id 一律忽略；
未登录时携带 anon_id，须为 UUID v4 格式。服务端写入 received_at 与 ip_hash；客户端 ts 与服务器
时间偏差超过 24 小时的事件改用 received_at 并标记 ts_corrected。接口校验后立即返回 202 及
accepted、rejected 计数；写入走异步队列（Redis Stream），worker 每批用 COPY 入库，失败重试并告警。

## 依赖

S3-MINI（会员小程序 v1）—— 本单用接口桩，对接点见 README「身份约定」。
