"""DeleteOperatingInfoHandler – 清理已完成工单的操作日志

数据范围:
    tb_operatinginfo.Deleted = 0
    且 InsertTime 超过 retain_days
    且关联工单已完成/关闭（WorkStatus in (9,10)）

注意（后端 serviceplatform-api-service 调研结论）:
    tb_operatinginfo 不是纯日志表，仍被业务读取：
      - RiskOrderService 列表筛选 EXISTS(... count(1)=1)
      - WorkFlowRuntimeService 取待办人、UserTrackService 取操作人、
        TimingTaskService / CarHornbillOrderService 发通知
    因此必须保留近期数据，只清理「已完成 + 超过保留期」的部分。
    该表也已收录在「双库按月清理_V4」脚本中，启用本处理器前请先确认
    两边不会重复清理（保留更小的范围即可）。

依赖索引: tb_operatinginfo(InsertTime) / tb_operatinginfo(WorkOrderId) / PRIMARY(Id)
"""
from __future__ import annotations

import datetime
import time

from base_handler import BaseHandler
from dbutil import connect, ph, write_job_log

SQL_SELECT = """
    SELECT o.Id, o.WorkOrderId
    FROM tb_operatinginfo o
    JOIN tb_workorderinfo w ON w.Id = o.WorkOrderId
    WHERE o.Deleted = 0
      AND w.Deleted = 0
      AND w.WorkStatus IN (9, 10)
      AND o.InsertTime < DATE_ADD(CURDATE(), INTERVAL -%s DAY)
      AND o.Id > %s
    ORDER BY o.Id
    LIMIT %s
"""

SQL_DELETE = "DELETE FROM tb_operatinginfo WHERE Id IN ({})"


class DeleteOperatingInfoHandler(BaseHandler):
    def __init__(
        self,
        connection_kwargs: dict,
        config: dict,
        cut_off_time: datetime.time | None = None,
        db_resolver=None,
        log_label: str | None = None,
    ) -> None:
        if cut_off_time is None:
            cut_off_time = datetime.time(hour=23, minute=0, second=0)
        super().__init__(cut_off_time, log_label=log_label)

        config = config or {}
        self.conn_kwargs = connection_kwargs
        self.db_tag = config.get('_db_tag')
        self.batch_size = config.get('batch_size', 1000)
        self.pause_seconds = config.get('pause_seconds', 1)
        self.retain_days = config.get('retain_days', 365)
        # Id 水位线：每批处理后被删除的最大 Id，保证下一批继续往后推进
        self.last_id = 0

    # --------------------------------------------------------
    # Implementation
    # --------------------------------------------------------
    def _process_once(self) -> bool:
        try:
            return self._process_batch()
        except Exception as e:
            self.log.error(f"处理过程中发生错误: {e}")
            return True

    def _process_batch(self) -> bool:
        with connect(self.conn_kwargs) as conn:
            try:
                with conn.cursor() as cur:
                    cur.execute(SQL_SELECT, (self.retain_days, self.last_id, self.batch_size))
                    rows = cur.fetchall()

                if not rows:
                    self.log.info("没有更多已完成工单的操作日志需要删除")
                    return True

                ids = [r["Id"] for r in rows]
                workorder_ids = [r["WorkOrderId"] for r in rows]
                self.last_id = ids[-1]
                self.log.info(f"本批删除 {len(ids)} 条操作日志，关联工单: {sorted(set(workorder_ids))[:10]}...")

                # 日志表检查要在写入之前做（其内部会 commit，不能放在删除事务中间）
                job_log_ok = self._ensure_job_log(conn)
                with conn.cursor() as cur:
                    deleted = cur.execute(SQL_DELETE.format(ph(ids)), ids)
                    if job_log_ok:
                        write_job_log(conn, self.__class__.__name__, "delete", self.db_tag,
                                      list(zip(workorder_ids, ids)))
                conn.commit()
                self.log.info(f"已从tb_operatinginfo删除 {deleted} 条记录")

                if self.pause_seconds:
                    time.sleep(self.pause_seconds)
                return False
            except Exception as e:
                conn.rollback()
                self.log.error(f"删除操作日志时发生错误，已回滚本批: {e}")
                raise
