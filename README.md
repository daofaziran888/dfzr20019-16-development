# 桥梁结构监测数据总线服务

接收各桥址传感器上报的位移、应变与振动数据，按桥梁分段和采集周期归集，将分析批次结果推送至第三方评估平台。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 静载试验基准与阈值审批联动

异常检测模块支持导入静载试验基准文件：评估员按**试验编号**（如 `F4`）与**加载步骤**登记参考挠度（毫米）。每次成功导入形成一个不可变的**基准轮次**，保存完整步骤快照；同一试验编号 + 同一报文内容（SHA-256）再次送达时复用原轮次。

```sh
# 1) 导入 F4 基准（第 4 加载步参考挠度 8 mm）；报文也可用“报文内容”传 JSON/CSV/原文
curl -X POST http://127.0.0.1:8000/api/baseline/imports -H 'Content-Type: application/json' -d '{
  "试验编号": "F4", "桥段": "青溪大桥第3跨", "载荷级别": "四级载荷",
  "加载步骤": [
    {"加载步骤": "1", "参考挠度": 1.2}, {"加载步骤": "2", "参考挠度": 3.5},
    {"加载步骤": "3", "参考挠度": 5.8}, {"加载步骤": "4", "参考挠度": 8},
    {"加载步骤": "5", "参考挠度": 11.0}
  ]}'
# 2) 缺中间加载步（如只有 1,2,4,5）返回 422，失败记录保留文件与已检步骤及原因：
curl http://127.0.0.1:8000/api/baseline/imports/{失败记录id}
# 3) 别段同名加载步（桥段/载荷级别与试验绑定不一致）返回 409 并明确拒绝
# 4) 评估员建立载荷基准评估单（评估申请），选定轮次并关联阈值方案
curl -X POST http://127.0.0.1:8000/api/baseline/evaluations -H 'Content-Type: application/json' -d '{
  "试验编号": "F4", "评估员": "评估员甲", "阈值方案编号": 4, "位移上限": "12"}'
# 5) 阈值审批接口用本次已关联的评估申请批准新位移上限（也可用专用
#    POST /api/threshold_cfg/{id}/approve）；完整评估单被消费，限值单固化当时轮次
curl -X POST http://127.0.0.1:8000/api/threshold_cfg/4/actions -H 'Content-Type: application/json' \
  -d '{"action": "启用方案", "评估申请编号": "EVAL-0001", "审批人": "审批员乙"}'
# 6) 实验员把第 4 步 8 更正为 10 并以新报文补传 -> 新轮次；同内容重发复用新轮次
# 7) 回执说明原上限依据已获批、以及补测后的新实验结果需要复核
curl http://127.0.0.1:8000/api/baseline/evaluations/1/receipt
# 8) 核查已签发限值当时使用的基准轮次、内容指纹与步骤快照
curl http://127.0.0.1:8000/api/baseline/limits?阈值方案id=4
```

主要接口：`POST/GET /api/baseline/imports`（`GET /api/baseline/imports/{id}` 取失败原因）、`GET /api/baseline/failures`、`GET /api/baseline/rounds[/{id}]`、`POST/GET /api/baseline/steps`、`POST/GET /api/baseline/evaluations[/{id}]`、`POST /api/baseline/evaluations/{id}/approve`、`GET /api/baseline/evaluations/{id}/receipt`、`POST /api/threshold_cfg/{id}/approve`、`GET /api/baseline/limits[/{id}]`、`GET /api/baseline/events`。逐步登记契约另见 `POST /api/intake/static_baseline`。基准数据保存在 `backend/runtime/baseline.sqlite3`（可用环境变量 `BASELINE_DB` 覆盖）。业务规则的全链路测试见 `backend/tests/test_baseline_feature.py`。
