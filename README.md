# orderhisclean
订单历史数据清理。

当前分支 `vhs` 为车务专用：拆分规则按 `ServiceProviderCode='1003'` 处理。
- 车务新实例删除非 1003（含 NULL）工单的工作流和资源数据，保留车务单据
- 旧主库删除 1003 工单的工作流和资源数据，保留其他单据

镜像 tag 带 `-vhs` 后缀，例如 `latest-vhs`、`0.0.11-vhs`。
